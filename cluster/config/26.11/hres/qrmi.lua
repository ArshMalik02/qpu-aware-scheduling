--[[
qrmi.lua: a stand-in for the QRMI Lua module, for qrmi_hres.lua. SIMULATED.

qrmi_hres.lua (qrmi-community/slurm-hres-plugins) talks to QPU backends only
through `require("qrmi")`, normally a C binding (qrmi.so) over the Rust
libqrmi. This file is a pure-Lua module with the same name and the subset of
that API the plugin calls, so the plugin runs unmodified. Instead of a real
backend, it reads our simulated calibration feed (../../../feed), which
already returns QRMI's ResourceStatus shape:

  qrmi.load_config(path)            -> cnf | nil, err
    cnf:resource_def(name)          -> { name, type, is_dynamic, environments } | nil, err
    cnf:free()
  qrmi.new_from_config(name, type, env) -> res | nil, err
    res:status()                    -> { status, status_reason, healthy, busy,
                                         capacity = { available_slots, max_slots } } | nil, err
    res:acquire()                   -> token | nil, err   (no reservation: a label only)
    res:release(token)              -> true               (nothing to release)
    res:detach(), res:free()

qrmi_config.json uses QRMI's format; a resource of type "qpu-aware-feed" sets
  QPU_FEED_URL  e.g. http://feed:8787
  QPU_FEED_QPU  the feed's QPU id, e.g. qpu0
status() is GET $QPU_FEED_URL/qpus/$QPU_FEED_QPU/state (timeout 3 s).

Lua has no HTTP or JSON in its standard library, so both are done by a short
`python3 -I` call (Python 3.12 is in the image), the same way qrmi_hres.lua
itself shells out. Arguments are passed as argv, never spliced into code.
]]

local M = {}
M._shim = "qpu-aware-scheduling feed shim (simulated)"

local function shq(s)
    return "'" .. tostring(s):gsub("'", "'\\''") .. "'"
end

-- Run python3 -I -c CODE ARGS...; parse "key=value" lines. Returns kv | nil, err.
local function py(code, ...)
    local args = {}
    for _, a in ipairs({ ... }) do
        args[#args + 1] = shq(a)
    end
    local cmd = "python3 -I -c " .. shq(code) .. " " .. table.concat(args, " ") .. " 2>&1"
    local p = io.popen(cmd)
    if not p then
        return nil, "cannot run python3"
    end
    local out = p:read("*a")
    p:close()
    local kv, err = {}, nil
    for line in out:gmatch("[^\n]+") do
        local k, v = line:match("^([%w_%.]+)=(.*)$")
        if k then
            kv[k] = v
        else
            err = (err and err .. " " or "") .. line
        end
    end
    if kv.error then
        return nil, kv.error
    end
    if next(kv) == nil then
        return nil, err or "no output"
    end
    return kv
end

-- One resource from a QRMI-format qrmi_config.json, as key=value lines.
local PY_DEF = [[
import json, sys
path, name = sys.argv[1], sys.argv[2]
try:
    cfg = json.load(open(path))
except Exception as e:
    print("error=cannot read %s: %s" % (path, e)); sys.exit()
for r in cfg.get("resources", []):
    if r.get("name") == name:
        print("name=%s" % r["name"]); print("type=%s" % r.get("type", ""))
        for k, v in (r.get("environment") or {}).items():
            print("env.%s=%s" % (k, v))
        sys.exit()
print("error=no resource named %s in %s" % (name, path))
]]

-- The feed's state for one QPU, as key=value lines.
local PY_STATUS = [[
import json, sys, urllib.request
url = sys.argv[1].rstrip("/") + "/qpus/" + sys.argv[2] + "/state"
try:
    s = json.load(urllib.request.urlopen(url, timeout=3))
except Exception as e:
    print("error=GET %s: %s" % (url, e)); sys.exit()
cap = s.get("capacity") or {}
for k, v in (("status", s.get("status")), ("status_reason", s.get("status_reason")),
             ("healthy", s.get("healthy")), ("busy", s.get("busy")),
             ("available_slots", cap.get("available_slots")), ("max_slots", cap.get("max_slots")),
             ("updated_at", s.get("updated_at"))):
    if v is not None:
        print("%s=%s" % (k, str(v).lower() if isinstance(v, bool) else str(v).replace("\n", " ")))
]]

local Config = {}
Config.__index = Config

function M.load_config(path)
    return setmetatable({ path = path }, Config)
end

function Config:resource_def(name)
    local kv, err = py(PY_DEF, self.path, name)
    if not kv then
        return nil, err
    end
    local env = {}
    for k, v in pairs(kv) do
        local e = k:match("^env%.(.+)$")
        if e then
            env[e] = v
        end
    end
    return { name = kv.name, type = kv.type, is_dynamic = false, environments = env }
end

function Config:free() end

local Resource = {}
Resource.__index = Resource

function M.new_from_config(name, rtype, env)
    if rtype ~= "qpu-aware-feed" then
        return nil, "this qrmi stand-in only supports type qpu-aware-feed, not " .. tostring(rtype)
    end
    if not (env and env.QPU_FEED_URL and env.QPU_FEED_QPU) then
        return nil, name .. ": QPU_FEED_URL and QPU_FEED_QPU must be set in qrmi_config.json"
    end
    return setmetatable({ name = name, url = env.QPU_FEED_URL, qpu = env.QPU_FEED_QPU }, Resource)
end

local function bool(v)
    if v == "true" then
        return true
    elseif v == "false" then
        return false
    end
    return nil
end

function Resource:status()
    local kv, err = py(PY_STATUS, self.url, self.qpu)
    if not kv then
        return nil, err
    end
    return {
        status = kv.status,
        status_reason = kv.status_reason,
        healthy = bool(kv.healthy),
        busy = bool(kv.busy),
        capacity = { available_slots = tonumber(kv.available_slots), max_slots = tonumber(kv.max_slots) },
    }
end

-- No backend reservation exists in the simulation: the token is only a label
-- that qrmi_hres.lua passes to the nodes and later hands back to release().
function Resource:acquire()
    return string.format("feed-%s-%d", self.qpu, os.time())
end

function Resource:release(_token)
    return true
end

function Resource:detach() end

function Resource:free() end

return M
