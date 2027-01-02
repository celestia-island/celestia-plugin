"""JSON-RPC parsing: dialect corners, batch, notifications, hostile ids."""

import json

import pytest

from celestia_plugin.jsonrpc import (
    INVALID_REQUEST,
    PARSE_ERROR,
    RpcError,
    parse_message,
)


def test_single_request_parses():
    (req,) = parse_message(json.dumps({"jsonrpc": "2.0", "id": 7, "method": "m", "params": {"a": 1}}))
    assert req.method == "m"
    assert req.id == 7
    assert req.params == {"a": 1}
    assert req.is_notification is False


def test_missing_id_is_notification():
    (req,) = parse_message(json.dumps({"jsonrpc": "2.0", "method": "m"}))
    assert req.is_notification is True
    assert req.id is None


def test_null_id_is_a_request_not_a_notification():
    # JSON-RPC 2.0 §4.1: id MAY be null on the wire — it is still a request.
    (req,) = parse_message(json.dumps({"jsonrpc": "2.0", "id": None, "method": "m"}))
    assert req.is_notification is False


def test_parse_error_on_garbage():
    with pytest.raises(RpcError) as excinfo:
        parse_message(b"\xff\xfe not json")
    assert excinfo.value.code == PARSE_ERROR


@pytest.mark.parametrize(
    "entry",
    [
        {"id": 1, "method": "m"},                       # jsonrpc missing
        {"jsonrpc": "1.0", "id": 1, "method": "m"},     # wrong version
        {"jsonrpc": "2.0", "id": 1},                    # method missing
        {"jsonrpc": "2.0", "id": 1, "method": ""},      # empty method
        {"jsonrpc": "2.0", "id": 1.5, "method": "m"},   # fractional id
        {"jsonrpc": "2.0", "id": [1], "method": "m"},   # array id
        {"jsonrpc": "2.0", "id": True, "method": "m"},  # bool id (int subclass)
        {"jsonrpc": "2.0", "id": 1, "method": "m", "params": [1, 2]},  # positional
        {"jsonrpc": "2.0", "id": 1, "method": "m", "params": "x"},     # string params
    ],
)
def test_invalid_entries_rejected(entry):
    with pytest.raises(RpcError) as excinfo:
        parse_message(json.dumps(entry))
    assert excinfo.value.code == INVALID_REQUEST


def test_batch_parses_to_list():
    batch = json.dumps(
        [
            {"jsonrpc": "2.0", "id": 1, "method": "a"},
            {"jsonrpc": "2.0", "method": "b"},  # notification
        ]
    )
    reqs = parse_message(batch)
    assert [r.method for r in reqs] == ["a", "b"]
    assert reqs[1].is_notification is True


def test_empty_batch_is_invalid():
    with pytest.raises(RpcError) as excinfo:
        parse_message("[]")
    assert excinfo.value.code == INVALID_REQUEST


def test_batch_with_invalid_entry_is_invalid():
    with pytest.raises(RpcError):
        parse_message(json.dumps([{"jsonrpc": "2.0", "id": 1, "method": "a"}, {"nope": True}]))


def test_params_default_to_empty_dict():
    (req,) = parse_message(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "m"}))
    assert req.params == {}


def test_invalid_request_preserves_valid_request_id():
    # JSON-RPC 2.0 §5: if a valid id was detected on an invalid request,
    # the error response MUST carry that id (not null).
    with pytest.raises(RpcError) as exc1:
        parse_message(json.dumps({"jsonrpc": "1.0", "id": 42, "method": "m"}))
    assert exc1.value.code == INVALID_REQUEST
    assert exc1.value.id == 42
    assert exc1.value.has_explicit_id is True

    # Explicit null id on invalid request is still preserved as null.
    with pytest.raises(RpcError) as exc2:
        parse_message(json.dumps({"jsonrpc": "1.0", "id": None, "method": "m"}))
    assert exc2.value.id is None
    assert exc2.value.has_explicit_id is True

    # Invalid id (bool / array / fractional float) yields id=None.
    for bad_id in (True, [1], 1.5):
        with pytest.raises(RpcError) as exc_bad:
            parse_message(json.dumps({"jsonrpc": "2.0", "id": bad_id, "method": "m"}))
        assert exc_bad.value.code == INVALID_REQUEST
        assert exc_bad.value.id is None


def test_rpc_error_code_bounds_and_payload():
    from celestia_plugin.jsonrpc import INTERNAL_ERROR, error_response

    err = RpcError(-32000, "app error", data={"detail": "x"})
    assert err.to_payload() == {"code": -32000, "message": "app error", "data": {"detail": "x"}}
    # Standard and app error boundaries accepted; out-of-range and bool rejected.
    RpcError(INTERNAL_ERROR, "ok")
    RpcError(-32099, "ok")
    for bad_code in (True, 0, -32604, -31999, -32100, -33000, "code"):
        with pytest.raises(ValueError):
            RpcError(bad_code, "bad")  # type: ignore[arg-type]

    resp = error_response(9, -32602, "bad params")
    assert resp.to_payload() == {
        "jsonrpc": "2.0",
        "id": 9,
        "error": {"code": -32602, "message": "bad params"},
    }
