"""BLE GATT OTA protocol, ported from HTMeshGattOTAHandler (no UI dependencies)."""

import asyncio
import hashlib
import logging
import struct

logger = logging.getLogger("htmeshterminalota")

# Service/characteristic UUIDs decoded from BLE_OTA_SERVICE_UUID / BLE_OTA_CHAR_UUID
# in ble_client.h (esp_bt_uuid_t.uuid128 stores bytes LSB-first, so the byte
# array there is reversed relative to the standard UUID string form below).
OTA_SERVICE_UUID = "efe3a80e-350e-099d-b34f-cf9b666ad12e"
OTA_CHAR_UUID = "ea84f92e-3c46-f188-e642-68ccadd2df6b"

# e_ble_ota_cmd_t
CMD_BEGIN = 0x01
CMD_METADATA = 0x02
CMD_TRANSACTION_INFO = 0x03
CMD_BLOCK_INFO = 0x04
CMD_CHUNK_TX = 0x05
CMD_BLOCK_CHECK = 0x06
CMD_BLOCK_COMPLETE = 0x07
CMD_CHUNK_RETRANSMIT = 0x08
CMD_VERIFY = 0x09
CMD_APPLY = 0x0A
CMD_RESTART = 0x0B

# e_ota_status_t (server side, BLE_ota.h -- second byte of any [cmd, status] response)
STATUS_OK = 0x00
STATUS_NAMES = {
    0x00: "OK",
    0x01: "ERROR",
    0x02: "INVALID_STATE",
    0x03: "CHECKSUM_FAIL",
    0x04: "WRITE_FAIL",
    0x05: "VERSION_REJECTED",  # offered firmware not strictly newer than running version
}


def describe_status(status):
    if status is None:
        return "N/A"
    return STATUS_NAMES.get(status, f"UNKNOWN(0x{status:02x})")


# Matches sdkconfig defaults CONFIG_HYPNTK_BLE_GATT_OTA_*
BLOCK_SIZE = 4096
TARGET_CHUNK_SIZE = 500
CHUNK_DELAY_S = 0.01
CMD_TIMEOUT_S = 8.0
MAX_BLOCK_CHECK_ROUNDS = 3

# Requested ATT MTU right after connecting. The chunk payload (500B) plus the
# 5-byte CHUNK_TX/RETRANSMIT header plus the 3-byte ATT header must fit inside
# whatever MTU actually gets negotiated, so the real per-connection chunk size
# is derived from it rather than assumed.
ATT_HEADER_SIZE = 3
CHUNK_HEADER_SIZE = 5  # struct "<BHH": cmd + chunk_index + chunk_len


def effective_chunk_size(mtu):
    return max(20, min(TARGET_CHUNK_SIZE, mtu - ATT_HEADER_SIZE - CHUNK_HEADER_SIZE))


async def negotiate_mtu(client):
    """Best-effort MTU negotiation right after connecting.

    bleak has no portable "request N bytes" call. On BlueZ the kernel
    negotiates the ATT MTU as part of the connection; _acquire_mtu() just
    surfaces that value (mtu_size otherwise silently defaults to 23). Other
    backends (Android/CoreBluetooth/WinRT) already negotiate their own
    maximum automatically during connect().
    """
    try:
        await client.get_services()
    except Exception:
        pass

    acquire = getattr(getattr(client, "_backend", None), "_acquire_mtu", None)
    if acquire is not None:
        try:
            await acquire()
        except Exception:
            pass

    try:
        return client.mtu_size
    except Exception:
        return 23


class OtaError(Exception):
    pass


async def _ota_cmd(client, payload, expect_opcode, timeout=CMD_TIMEOUT_S):
    logger.debug("TX cmd=0x%02x len=%d bytes=%s", payload[0], len(payload), payload.hex())
    await asyncio.wait_for(client.write_gatt_char(OTA_CHAR_UUID, payload, response=True), timeout)
    rsp = await asyncio.wait_for(client.read_gatt_char(OTA_CHAR_UUID), timeout)
    logger.debug("RX cmd=0x%02x len=%d bytes=%s", expect_opcode, len(rsp), rsp.hex())
    if len(rsp) < 2 or rsp[0] != expect_opcode or rsp[1] != STATUS_OK:
        status = rsp[1] if len(rsp) > 1 else None
        logger.warning(
            "cmd 0x%02x failed: status=%s raw=%s", expect_opcode, describe_status(status), rsp.hex()
        )
        raise OtaError(f"cmd 0x{expect_opcode:02x} failed (status={describe_status(status)})")
    return rsp


async def _block_check(client, chunk_count, timeout=CMD_TIMEOUT_S):
    logger.debug("TX cmd=0x%02x (BLOCK_CHECK)", CMD_BLOCK_CHECK)
    await asyncio.wait_for(
        client.write_gatt_char(OTA_CHAR_UUID, bytes([CMD_BLOCK_CHECK]), response=True), timeout
    )
    rsp = await asyncio.wait_for(client.read_gatt_char(OTA_CHAR_UUID), timeout)
    logger.debug("RX cmd=0x%02x len=%d bytes=%s", CMD_BLOCK_CHECK, len(rsp), rsp.hex())
    if len(rsp) < 1 or rsp[0] != CMD_BLOCK_CHECK:
        logger.warning("BLOCK_CHECK failed, raw=%s", rsp.hex())
        raise OtaError("BLOCK_CHECK failed")
    missing = [ci for ci in range(chunk_count) if (1 + ci) >= len(rsp) or rsp[1 + ci] != 0xFF]
    if missing:
        logger.debug("BLOCK_CHECK missing chunks: %s", missing)
    return missing


async def run_ota(client, firmware, major, minor, patch, chunk_size, on_progress, on_log):
    size = len(firmware)
    checksum = hashlib.sha256(firmware).digest()
    ver = (major << 11) | (minor << 6) | patch

    async def send_chunk(block_data, ci, cmd_id):
        off = ci * chunk_size
        data = block_data[off : off + chunk_size]
        pkt = struct.pack("<BHH", cmd_id, ci, len(data)) + data
        logger.debug(
            "TX cmd=0x%02x (%s) idx=%d len=%d",
            cmd_id,
            "CHUNK_TX" if cmd_id == CMD_CHUNK_TX else "CHUNK_RETRANSMIT",
            ci,
            len(data),
        )
        await client.write_gatt_char(OTA_CHAR_UUID, pkt, response=False)
        await asyncio.sleep(CHUNK_DELAY_S)

    on_log(f"OTA started: {size} bytes, version {major}.{minor}.{patch}, chunk_size={chunk_size}")

    on_progress(0, "BEGIN...")
    await _ota_cmd(client, bytes([CMD_BEGIN]), CMD_BEGIN)
    on_log("BEGIN OK")

    on_progress(0, "METADATA...")
    meta = struct.pack("<BII", CMD_METADATA, ver, size) + checksum
    await _ota_cmd(client, meta, CMD_METADATA)
    on_log("METADATA OK")

    total_blocks = (size + BLOCK_SIZE - 1) // BLOCK_SIZE
    on_progress(0, "TRANSACTION_INFO...")
    txn = struct.pack("<BIIH", CMD_TRANSACTION_INFO, total_blocks, BLOCK_SIZE, chunk_size)
    await _ota_cmd(client, txn, CMD_TRANSACTION_INFO)
    on_log(f"TRANSACTION_INFO OK ({total_blocks} blocks)")

    for blk in range(total_blocks):
        offset = blk * BLOCK_SIZE
        block_data = firmware[offset : offset + BLOCK_SIZE]
        chunk_count = (len(block_data) + chunk_size - 1) // chunk_size

        info = struct.pack("<BIHH", CMD_BLOCK_INFO, blk, chunk_count, chunk_size)
        await _ota_cmd(client, info, CMD_BLOCK_INFO)

        for ci in range(chunk_count):
            await send_chunk(block_data, ci, CMD_CHUNK_TX)
            done = min(offset + (ci + 1) * chunk_size, size)
            on_progress(int(done * 100 / size), f"Block {blk + 1}/{total_blocks}")

        block_ok = False
        for _round in range(MAX_BLOCK_CHECK_ROUNDS):
            missing = await _block_check(client, chunk_count)
            if not missing:
                block_ok = True
                break
            for ci in missing:
                await send_chunk(block_data, ci, CMD_CHUNK_RETRANSMIT)
        if not block_ok:
            raise OtaError(f"block {blk} retransmit failed")

        await _ota_cmd(client, bytes([CMD_BLOCK_COMPLETE]), CMD_BLOCK_COMPLETE)
        done_pct = int(min(offset + BLOCK_SIZE, size) * 100 / size)
        on_log(f"Block {blk + 1}/{total_blocks} complete ({done_pct}%)")

    on_progress(100, "VERIFY...")
    await _ota_cmd(client, bytes([CMD_VERIFY]), CMD_VERIFY)
    on_log("VERIFY OK")

    on_progress(100, "APPLY...")
    await _ota_cmd(client, bytes([CMD_APPLY]), CMD_APPLY)
    on_log("APPLY OK")

    on_progress(100, "Restarting device...")
    try:
        await asyncio.wait_for(
            client.write_gatt_char(OTA_CHAR_UUID, bytes([CMD_RESTART]), response=True),
            CMD_TIMEOUT_S,
        )
    except Exception:
        pass  # device reboots immediately; the write may never be acked

    on_progress(100, "OTA complete")
    on_log("OTA complete, device restarting")
