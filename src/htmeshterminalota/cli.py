"""Terminal entry point: scan for MACs listed in config.json, then OTA them
2 at a time (configurable) via BLE GATT, and publish a report."""

import argparse
import asyncio
import json
import logging
import os
import time

from bleak import BleakClient, BleakScanner

from .ble_ota import effective_chunk_size, negotiate_mtu, run_ota
from .report import DeviceResult, print_report_table, save_report_json

LOG_DIR = "log"
DEFAULT_CONCURRENCY = 2
DEFAULT_SCAN_TIMEOUT_S = 10.0

logger = logging.getLogger("htmeshterminalota")
logger.setLevel(logging.DEBUG)


def setup_file_logging():
    os.makedirs(LOG_DIR, exist_ok=True)
    log_path = os.path.join(LOG_DIR, f"{time.strftime('%Y%m%d_%H%M%S')}.log")

    handler = logging.FileHandler(log_path, encoding="utf-8")
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(
        logging.Formatter(
            fmt="%(asctime)s.%(msecs)03d %(levelname)-8s %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    logger.addHandler(handler)
    logger.info("=== log started: %s ===", os.path.abspath(log_path))
    return log_path


def load_json(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def load_config(path):
    cfg = load_json(path)
    if "firmware" not in cfg:
        raise ValueError(f"{path}: missing required 'firmware' field")

    macs = cfg.get("macs", [])
    if not isinstance(macs, list) or not all(isinstance(m, str) for m in macs):
        raise ValueError(f"{path}: 'macs' must be a JSON array of MAC address strings")
    # de-dup while preserving order
    seen = set()
    deduped = []
    for m in macs:
        addr = m.upper()
        if addr not in seen:
            seen.add(addr)
            deduped.append(addr)
    cfg["macs"] = deduped

    version = cfg.get("version", {})
    cfg["version"] = {
        "major": int(version.get("major", 1)),
        "minor": int(version.get("minor", 0)),
        "patch": int(version.get("patch", 0)),
    }
    cfg["concurrency"] = max(1, int(cfg.get("concurrency", DEFAULT_CONCURRENCY)))
    cfg["scan_timeout"] = float(cfg.get("scan_timeout", DEFAULT_SCAN_TIMEOUT_S))
    return cfg


async def discover_devices(target_macs, timeout):
    """Scan for target_macs and return (scanner, found).

    The caller must stop() the scanner only after connecting to (or giving
    up on) every discovered device. BlueZ/bleak forget an unpaired
    ("temporary") device shortly after scanning stops, which makes a later
    connect() fail instantly or hang until timeout -- so scanning is kept
    alive across the whole discover+flash cycle instead of just discovery.
    """
    print(f"Scanning for {len(target_macs)} device(s) ({timeout:.0f}s timeout)...")
    found = {}
    remaining = set(target_macs)

    def detection_callback(device, advertisement_data):
        addr = device.address.upper()
        if addr in remaining:
            remaining.discard(addr)
            found[addr] = device
            print(f"  found {addr} ({device.name or 'unknown'}), rssi={advertisement_data.rssi}")

    scanner = BleakScanner(detection_callback=detection_callback)
    await scanner.start()

    elapsed = 0.0
    step = 0.25
    while remaining and elapsed < timeout:
        await asyncio.sleep(step)
        elapsed += step

    return scanner, found  # address -> BLEDevice


async def connect_and_flash(device, firmware, version, result: DeviceResult):
    address = result.address
    result.status = "in_progress"
    result.started_at = time.time()

    def on_progress(pct, text):
        print(f"  [{address}] {pct:3d}% {text}")

    def on_log(message):
        logger.info("%s: %s", address, message)

    client = None
    try:
        print(f"[{address}] connecting...")
        client = BleakClient(device)
        await client.connect(timeout=15)

        mtu = await negotiate_mtu(client)
        chunk_size = effective_chunk_size(mtu)
        print(f"[{address}] connected, MTU={mtu}, chunk_size={chunk_size}")

        await run_ota(
            client,
            firmware,
            version["major"],
            version["minor"],
            version["patch"],
            chunk_size,
            on_progress,
            on_log,
        )
        result.status = "done"
        print(f"[{address}] OTA done")
    except Exception as exc:
        logger.exception("%s: OTA failed", address)
        result.status = "failed"
        result.error = str(exc) or f"{type(exc).__name__} (see log for details)"
        print(f"[{address}] OTA FAILED: {result.error}")
    finally:
        if client is not None and client.is_connected:
            try:
                await client.disconnect()
            except Exception:
                pass
        result.finished_at = time.time()


async def run_batch(devices_by_addr, target_macs, firmware, version, concurrency):
    results = {addr: DeviceResult(address=addr) for addr in target_macs}
    for addr in target_macs:
        if addr not in devices_by_addr:
            results[addr].status = "not_found"

    to_flash = [addr for addr in target_macs if addr in devices_by_addr]
    if not to_flash:
        return list(results.values())

    semaphore = asyncio.Semaphore(concurrency)

    async def worker(addr):
        async with semaphore:
            device = devices_by_addr[addr]
            results[addr].name = device.name or ""
            await connect_and_flash(device, firmware, version, results[addr])

    # Sliding window, not a fixed batch barrier: at most `concurrency` OTAs run
    # at once, and the instant one finishes (done or failed) the next queued
    # device takes its slot immediately, rather than waiting for a whole pair
    # to finish before starting the next pair.
    print(f"Flashing {len(to_flash)} device(s), {concurrency} at a time...")
    await asyncio.gather(*(worker(addr) for addr in to_flash))
    return list(results.values())


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Batch BLE GATT OTA updater (terminal only)")
    p.add_argument(
        "--config", default="config.json", help="JSON config with firmware path/version/macs"
    )
    return p.parse_args(argv)


async def async_main(args):
    config = load_config(args.config)
    macs = config["macs"]
    if not macs:
        print(f"No MAC addresses in {args.config}, nothing to do.")
        return

    firmware_path = config["firmware"]
    if not os.path.isfile(firmware_path):
        raise FileNotFoundError(f"firmware file not found: {firmware_path}")
    with open(firmware_path, "rb") as f:
        firmware = f.read()

    v = config["version"]
    print(
        f"Firmware: {firmware_path} ({len(firmware)} bytes), "
        f"version {v['major']}.{v['minor']}.{v['patch']}"
    )

    scanner, devices_by_addr = await discover_devices(macs, config["scan_timeout"])
    missing = [m for m in macs if m not in devices_by_addr]
    if missing:
        print(f"Warning: {len(missing)} device(s) not found during scan: {', '.join(missing)}")

    try:
        results = await run_batch(devices_by_addr, macs, firmware, v, config["concurrency"])
    finally:
        await scanner.stop()

    print_report_table(results)
    save_report_json(results, args.config)


def main():
    setup_file_logging()
    args = parse_args()
    asyncio.run(async_main(args))


if __name__ == "__main__":
    main()
