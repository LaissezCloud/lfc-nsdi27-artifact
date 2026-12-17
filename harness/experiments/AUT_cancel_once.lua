local ids = {}
local i = 1
local base = "/"

function init(args)
  local f = assert(io.open(args[1], "r"))
  for line in f:lines() do
    if #line > 0 then table.insert(ids, line) end
  end
  f:close()
  base = args[2] or "/"
end

function request()
  if i > #ids then io.write("WRK_DONE\n"); io.flush(); return nil end
  local id = ids[i]; i = i + 1
  return wrk.format("DELETE", base .. id)
end

function done(summary, latency, requests)
  io.write(string.format("loaded %d ids, sent %d\n", #ids, i-1))
end
