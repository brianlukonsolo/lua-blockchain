package.path = "/app/?.lua;/app/?/init.lua;" .. package.path

local client_ip = require("classes.client_ip")

local function assert_equal(actual, expected, message)
    if actual ~= expected then
        error((message or "values differ") .. ": expected " .. tostring(expected) .. ", got " .. tostring(actual))
    end
end

local function bytes_text(bytes)
    return bytes and table.concat(bytes, ".") or "nil"
end

-- parsing
assert_equal(bytes_text(client_ip.parse_address("192.0.2.7")), "192.0.2.7", "plain IPv4")
assert_equal(client_ip.parse_address("256.1.1.1"), nil, "IPv4 octet over 255")
assert_equal(client_ip.parse_address("01.2.3.4"), nil, "IPv4 leading zero")
assert_equal(client_ip.parse_address("1.2.3"), nil, "short IPv4")
assert_equal(client_ip.parse_address("unknown"), nil, "not an address")
assert_equal(client_ip.parse_address(""), nil, "empty")
assert_equal(#client_ip.parse_address("2001:db8::1"), 16, "compressed IPv6")
assert_equal(#client_ip.parse_address("2001:db8:0:0:0:0:0:1"), 16, "full IPv6")
assert_equal(#client_ip.parse_address("::"), 16, "IPv6 unspecified")
assert_equal(#client_ip.parse_address("[::1]"), 16, "bracketed IPv6")
assert_equal(client_ip.parse_address("1::2::3"), nil, "two :: groups")
assert_equal(client_ip.parse_address("12345::1"), nil, "IPv6 group too long")
assert_equal(client_ip.parse_address("1:2:3:4:5:6:7:8:9"), nil, "too many IPv6 groups")
assert_equal(bytes_text(client_ip.parse_address("::ffff:198.51.100.4")), "198.51.100.4", "IPv4-mapped IPv6 becomes IPv4")

-- ranges
local ranges, errors = client_ip.parse_ranges({ "10.0.0.0/8", "172.30.250.10", "2001:db8::/32" })
assert_equal(#ranges, 3, "three ranges")
assert_equal(#errors, 0, "no errors")
local _, bad = client_ip.parse_ranges({ "10.0.0.0/33", "not-an-ip", "::1/129" })
assert_equal(#bad, 3, "bad ranges are reported")

assert_equal(client_ip.is_trusted("10.200.3.4", ranges), true, "inside /8")
assert_equal(client_ip.is_trusted("11.0.0.1", ranges), false, "outside /8")
assert_equal(client_ip.is_trusted("172.30.250.10", ranges), true, "exact address")
assert_equal(client_ip.is_trusted("172.30.250.11", ranges), false, "next address")
assert_equal(client_ip.is_trusted("2001:db8:ffff::5", ranges), true, "inside IPv6 /32")
assert_equal(client_ip.is_trusted("2001:db9::5", ranges), false, "outside IPv6 /32")
assert_equal(client_ip.is_trusted("::ffff:10.1.1.1", ranges), true, "IPv4-mapped matches an IPv4 range")
local odd = client_ip.parse_ranges({ "192.168.4.0/22" })
assert_equal(client_ip.is_trusted("192.168.7.255", odd), true, "inside /22")
assert_equal(client_ip.is_trusted("192.168.8.0", odd), false, "outside /22")

-- resolving the client
local proxy = client_ip.parse_ranges({ "172.30.250.10" })
assert_equal(client_ip.resolve("203.0.113.9", "1.2.3.4", proxy), "203.0.113.9",
    "X-Forwarded-For from a client that is not a trusted proxy is ignored")
assert_equal(client_ip.resolve("203.0.113.9", "1.2.3.4", {}), "203.0.113.9",
    "with no trusted proxies the header is ignored")
assert_equal(client_ip.resolve("172.30.250.10", "198.51.100.20", proxy), "198.51.100.20",
    "a trusted proxy's header gives the client")
assert_equal(client_ip.resolve("172.30.250.10", "6.6.6.6, 198.51.100.20", proxy), "198.51.100.20",
    "a forged entry added by the client is skipped")
assert_equal(client_ip.resolve("172.30.250.10", { "6.6.6.6", "198.51.100.20" }, proxy), "198.51.100.20",
    "repeated headers are joined")
local chain = client_ip.parse_ranges({ "172.30.250.10", "10.0.0.0/8" })
assert_equal(client_ip.resolve("172.30.250.10", "198.51.100.20, 10.1.1.1", chain), "198.51.100.20",
    "trusted hops are skipped")
assert_equal(client_ip.resolve("172.30.250.10", "garbage", proxy), "172.30.250.10",
    "a malformed header falls back to the proxy address")
assert_equal(client_ip.resolve("172.30.250.10", "garbage, 198.51.100.20", proxy), "198.51.100.20",
    "garbage left of the real client is never reached")
assert_equal(client_ip.resolve("172.30.250.10", nil, proxy), "172.30.250.10",
    "no header falls back to the proxy address")
assert_equal(client_ip.resolve("172.30.250.10", "2001:db8::77", proxy), "2001:db8::77",
    "IPv6 clients work")

print("All client IP tests passed")
