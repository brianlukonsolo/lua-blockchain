package.path = "/app/?.lua;/app/?/init.lua;" .. package.path
package.cpath = "/usr/lib/x86_64-linux-gnu/lua/5.1/?.so;" .. package.cpath

local hashing = require("classes.hashing")

local function assert_equal(actual, expected, message)
    if actual ~= expected then
        error((message or "values differ") .. ": expected " .. tostring(expected) .. ", got " .. tostring(actual))
    end
end

-- SHA-256 test vectors (FIPS 180-2)
assert_equal(hashing.sha256("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", "sha256 of abc")
assert_equal(hashing.sha256(""), "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "sha256 of empty string")
assert_equal(hashing.sha256("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
    "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1", "sha256 of the 448-bit vector")
assert_equal(hashing.sha256(string.rep("a", 1000000)),
    "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0", "sha256 of one million a's")
assert_equal(hashing.sha256(42), hashing.sha256("42"), "numbers are hashed as their string form")

-- base64 (RFC 4648 test vectors)
local vectors = {
    { "", "" }, { "f", "Zg==" }, { "fo", "Zm8=" }, { "foo", "Zm9v" },
    { "foob", "Zm9vYg==" }, { "fooba", "Zm9vYmE=" }, { "foobar", "Zm9vYmFy" },
}
for _, vector in ipairs(vectors) do
    assert_equal(hashing.encode_base64(vector[1]), vector[2], "encode " .. vector[1])
    assert_equal(hashing.decode_base64(vector[2]), vector[1], "decode " .. vector[2])
end

-- binary round trip, including every byte value
local bytes = {}
for i = 0, 255 do
    bytes[#bytes + 1] = string.char(i)
end
local binary = table.concat(bytes)
assert_equal(hashing.decode_base64(hashing.encode_base64(binary)), binary, "binary round trip")

-- whitespace and line breaks are ignored; invalid characters are rejected
assert_equal(hashing.decode_base64("Zm9v\nYmFy\r\n"), "foobar", "whitespace is ignored")
assert_equal(hashing.decode_base64("Zm9v$mFy"), nil, "invalid characters are rejected")
assert_equal(hashing.decode_base64("Zm9v-mFy"), nil, "url-safe alphabet is rejected")

print("All hashing tests passed")
