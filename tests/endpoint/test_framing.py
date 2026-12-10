# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import io

import pytest

from endpoint.driver import FRAMING

BOUNDARY = "0123456789abcdef0123456789abcdef"


def test_encode_and_read_round_trip():
    value = {"text": "snowman ☃", "nested": [1, {"ok": True}]}
    reader = FRAMING.FrameReader(io.BytesIO(FRAMING.encode(BOUNDARY, "reply", value)), BOUNDARY)
    assert reader.read() == ("reply", value)
    assert reader.read() is None


def test_reader_skips_banner_and_wrong_boundary_prefix():
    wrong = "f" * 32
    data = (f"login banner\n{wrong} ping 2\n{BOUNDARY} ping 2\n{{}}\n{BOUNDARY} end\n").encode("ascii")
    reader = FRAMING.FrameReader(io.BytesIO(data), BOUNDARY)
    assert reader.read() == ("ping", {})


@pytest.mark.parametrize(
    "data",
    [
        (BOUNDARY + " request x\n").encode("ascii"),
        (BOUNDARY + " request 02\n{}").encode("ascii"),
        (BOUNDARY + " request 2\n{").encode("ascii"),
        (BOUNDARY + " request 2\n{}\n" + "f" * 32 + " end\n").encode("ascii"),
        (BOUNDARY + " request 1\nx\n" + BOUNDARY + " end\n").encode("ascii"),
        (BOUNDARY + " request 2\n[]\n" + BOUNDARY + " end\n").encode("ascii"),
    ],
)
def test_reader_rejects_malformed_frames(data):
    with pytest.raises(FRAMING.FrameError):
        FRAMING.FrameReader(io.BytesIO(data), BOUNDARY).read()


def test_reader_rejects_noise_over_limit():
    stream = io.BytesIO(b"x" * (FRAMING.MAX_NOISE + 1))
    with pytest.raises(FRAMING.FrameError, match="noise"):
        FRAMING.FrameReader(stream, BOUNDARY).read()


def test_reader_rejects_length_over_limit_before_reading_body():
    header = f"{BOUNDARY} request {FRAMING.MAX_FRAME + 1}\n".encode("ascii")
    with pytest.raises(FRAMING.FrameError, match="MAX_FRAME"):
        FRAMING.FrameReader(io.BytesIO(header), BOUNDARY).read()


def test_encode_rejects_non_object_and_invalid_kind():
    with pytest.raises(TypeError):
        FRAMING.encode(BOUNDARY, "request", [])
    with pytest.raises(ValueError):
        FRAMING.encode(BOUNDARY, "BadKind", {})
