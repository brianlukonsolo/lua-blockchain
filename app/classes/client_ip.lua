---
--- Works out the real client IP address when the node runs behind a reverse proxy
--- (for example Caddy terminating HTTPS).
---
--- X-Forwarded-For can be forged by anyone, so it is only read when the request comes
--- from a trusted proxy. It is then read right to left, skipping trusted proxies; the
--- first address that is not a trusted proxy is the client. This is the same rule as
--- nginx's real_ip_recursive.
---
local client_ip = {}

local function trim(value)
    return tostring(value or ""):gsub("^%s+", ""):gsub("%s+$", "")
end

local function parse_ipv4(text)
    local parts = { text:match("^(%d+)%.(%d+)%.(%d+)%.(%d+)$") }
    if #parts ~= 4 then
        return nil
    end

    local bytes = {}
    for index, part in ipairs(parts) do
        if #part > 3 or (#part > 1 and part:sub(1, 1) == "0") then
            return nil
        end
        local value = tonumber(part)
        if not value or value > 255 then
            return nil
        end
        bytes[index] = value
    end

    return bytes
end

local function parse_ipv6_groups(text)
    if text == "" then
        return {}
    end

    local groups = {}
    for group in (text .. ":"):gmatch("([^:]*):") do
        if not group:match("^%x%x?%x?%x?$") then
            return nil
        end
        groups[#groups + 1] = tonumber(group, 16)
    end

    return groups
end

local function parse_ipv6(text)
    -- an IPv4 tail such as ::ffff:192.0.2.1 becomes two 16-bit groups
    local head, ipv4_tail = text:match("^(.*:)(%d+%.%d+%.%d+%.%d+)$")
    if ipv4_tail then
        local ipv4 = parse_ipv4(ipv4_tail)
        if not ipv4 then
            return nil
        end
        text = head .. string.format("%x:%x", ipv4[1] * 256 + ipv4[2], ipv4[3] * 256 + ipv4[4])
    end

    local groups
    local left, right = text:match("^(.-)::(.*)$")
    if left then
        if right:find("::", 1, true) then
            return nil
        end
        local left_groups = parse_ipv6_groups(left)
        local right_groups = parse_ipv6_groups(right)
        if not left_groups or not right_groups or #left_groups + #right_groups > 7 then
            return nil
        end
        groups = {}
        for _, group in ipairs(left_groups) do
            groups[#groups + 1] = group
        end
        for _ = 1, 8 - #left_groups - #right_groups do
            groups[#groups + 1] = 0
        end
        for _, group in ipairs(right_groups) do
            groups[#groups + 1] = group
        end
    else
        groups = parse_ipv6_groups(text)
        if not groups or #groups ~= 8 then
            return nil
        end
    end

    local bytes = {}
    for _, group in ipairs(groups) do
        bytes[#bytes + 1] = math.floor(group / 256)
        bytes[#bytes + 1] = group % 256
    end

    -- treat IPv4-mapped IPv6 (::ffff:a.b.c.d) as the IPv4 address
    local mapped = true
    for index = 1, 10 do
        if bytes[index] ~= 0 then
            mapped = false
            break
        end
    end
    if mapped and bytes[11] == 255 and bytes[12] == 255 then
        return { bytes[13], bytes[14], bytes[15], bytes[16] }
    end

    return bytes
end

-- Returns the address as a list of bytes (4 for IPv4, 16 for IPv6), or nil.
function client_ip.parse_address(text)
    text = trim(text)
    if text == "" then
        return nil
    end

    -- allow [::1] as written in some headers
    text = text:match("^%[(.+)%]$") or text
    if text:find(":", 1, true) then
        return parse_ipv6(text)
    end

    return parse_ipv4(text)
end

-- "10.0.0.0/8", "2001:db8::/32" or a single address. Returns a range or nil, error.
function client_ip.parse_range(text)
    text = trim(text)
    local address_text, prefix_text = text:match("^(.-)/(%d+)$")
    address_text = address_text or text

    local bytes = client_ip.parse_address(address_text)
    if not bytes then
        return nil, "invalid trusted proxy address: " .. text
    end

    local max_prefix = #bytes * 8
    local prefix = prefix_text and tonumber(prefix_text) or max_prefix
    if prefix > max_prefix then
        return nil, "invalid trusted proxy prefix length: " .. text
    end

    return { bytes = bytes, prefix = prefix, text = text }
end

function client_ip.parse_ranges(list)
    local ranges, errors = {}, {}
    for _, entry in ipairs(list or {}) do
        local range, err = client_ip.parse_range(entry)
        if range then
            ranges[#ranges + 1] = range
        else
            errors[#errors + 1] = err
        end
    end

    return ranges, errors
end

local function in_range(bytes, range)
    if #bytes ~= #range.bytes then
        return false
    end

    local remaining = range.prefix
    for index = 1, #bytes do
        if remaining <= 0 then
            return true
        end
        local bits = math.min(remaining, 8)
        local divisor = 2 ^ (8 - bits)
        if math.floor(bytes[index] / divisor) ~= math.floor(range.bytes[index] / divisor) then
            return false
        end
        remaining = remaining - bits
    end

    return true
end

function client_ip.is_trusted(address, ranges)
    local bytes = type(address) == "table" and address or client_ip.parse_address(address)
    if not bytes then
        return false
    end

    for _, range in ipairs(ranges or {}) do
        if in_range(bytes, range) then
            return true
        end
    end

    return false
end

-- The client address for a request: remote_addr, unless that is a trusted proxy.
function client_ip.resolve(remote_addr, forwarded_for, ranges)
    remote_addr = trim(remote_addr)
    if not ranges or #ranges == 0 or not client_ip.is_trusted(remote_addr, ranges) then
        return remote_addr
    end

    if type(forwarded_for) == "table" then
        forwarded_for = table.concat(forwarded_for, ",")
    end

    local hops = {}
    for entry in tostring(forwarded_for or ""):gmatch("[^,]+") do
        hops[#hops + 1] = trim(entry)
    end

    local client = remote_addr
    for index = #hops, 1, -1 do
        local hop = hops[index]
        if not client_ip.parse_address(hop) then
            -- a malformed hop cannot be trusted; keep the last good one
            return client
        end
        client = hop
        if not client_ip.is_trusted(hop, ranges) then
            return hop
        end
    end

    return client
end

return client_ip
