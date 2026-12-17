'use strict'
const http = require('node:http')
const { randomInt, randomUUID } = require('node:crypto')
const { WebSocketServer, WebSocket } = require('ws')

// A room has exactly one authority. It alone can publish money or inventory.
const actions = new Set([
  'skip_intro', 'finish_day', 'stock_shelf', 'unstock_shelf', 'set_price', 'buy_crate', 'buy_license',
  'place_furniture', 'sell_furniture', 'expand_store', 'decorate', 'scan_item', 'complete_payment',
  'pickup_crate', 'drop_crate', 'toss_crate', 'catch_crate', 'rack_crate', 'recycle_crate',
  'bonk_thief', 'stop_thief', 'shoo_raccoon', 'mop_spill', 'trash_litter', 'flip_breaker',
  'fix_fridge', 'override_kiosk', 'toggle_open_sign', 'update_avatar'
])
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value)
const sequence = value => Number.isSafeInteger(value) && value >= 1 && value <= 2147483647
function valid(packet, host) {
  switch (packet.type) {
    case 'player_state':
      return Array.isArray(packet.pos) && packet.pos.length === 3 &&
        packet.pos.every(v => Number.isFinite(v) && Math.abs(v) < 2048) &&
        Number.isFinite(packet.yaw) && Number.isFinite(packet.pitch) &&
        Number.isInteger(packet.tool) && packet.tool >= 0 && packet.tool <= 4 &&
        typeof packet.anim === 'string' && packet.anim.length < 32 && sequence(packet.epoch)
    case 'action_rpc':
      return !host && actions.has(packet.action) && object(packet.args) && sequence(packet.seq) && sequence(packet.epoch)
    case 'resync': return !host
    case 'full_snapshot': return host && object(packet.store) && sequence(packet.serial) && sequence(packet.epoch)
    case 'world_tick': return host && object(packet.core) && object(packet.delta) && sequence(packet.serial) && sequence(packet.epoch)
    default: return false
  }
}

const PROTOCOL = 3
const service = 'corner-market'
const integer = (value, fallback, min, max) =>
  Number.isInteger(Number(value)) && Number(value) >= min && Number(value) <= max ? Number(value) : fallback
const waiting = (callback, delay) => setTimeout(callback, delay).unref()

// A single instance owns a code space. Codes are kept out of circulation after
// expiry, so that a reconnect cannot accidentally join somebody else's shop.
function start(port = Number(process.env.PORT || 3002), address = process.env.BIND || '0.0.0.0', options = {}) {
  const rooms = new Map()
  const expired = new Map()
  const capacity = integer(options.capacity ?? process.env.MAX_ROOMS, 150, 1, 9000)
  const grace = integer(options.grace, integer(process.env.RESUME_SECONDS, 90, 20, 600) * 1000, 25, 600000)
  const stats = { accepted: 0, rejected: 0, resumed: 0, closed: 0, throttled: 0 }
  let ending = false
  const server = options.tls ? require('node:https').createServer(options.tls) : http.createServer()
  server.on('request', (req, res) => {
    const health = req.url === '/health' && ['GET', 'HEAD'].includes(req.method)
    res.writeHead(!health ? 404 : (ending ? 503 : 200), { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' })
    res.end(JSON.stringify(health ? { service, protocol: PROTOCOL, ready: !ending } : { error: 'Not found' }))
  })
  const sockets = new WebSocketServer({ server, maxPayload: 2097152, perMessageDeflate: false, clientTracking: true })
  function send(ws, packet) {
    if (ws?.readyState !== WebSocket.OPEN) return
    try { ws.send(JSON.stringify(packet)) } catch { ws.close(1008, 'Check packet') }
  }
  function allocate() {
    if (rooms.size >= capacity) return
    const first = randomInt(9000)
    for (let i = 0; i < 9000; i++) {
      const code = String(1000 + ((first + i) % 9000))
      if (!rooms.has(code) && !expired.has(code)) return code
    }
  }
  function end(room) {
    if (!rooms.delete(room.code)) return
    stats.closed++
    clearTimeout(room.timeout)
    clearTimeout(room.hold)
    expired.set(room.code, Date.now() + 120000)
    if (room.guest) {
      send(room.guest, { type: 'error', message: 'Room expired' })
      room.guest.close(1000, 'Room expired')
    }
    room.guest = room.host = null
  }
  function leave(ws, deliberate) {
    const room = ws.room
    if (!room || room[ws.role] !== ws) return
    room[ws.role] = null
    if (ws.role === 'host') {
      if (deliberate) return end(room)
      room.timeout = waiting(() => end(room), grace)
    } else {
      if (deliberate) room.guestKey = null
      else room.hold = waiting(() => { room.guestKey = null }, grace)
    }
    send(ws.role === 'host' ? room.guest : room.host, { type: 'peer_left', waiting: !deliberate })
  }
  sockets.on('connection', ws => {
    if (ending || sockets.clients.size > capacity * 2 + 32) return ws.close(1013, 'Busy')
    ws.alive = true
    let tokens = 132
    let budget = 4194304
    let errors = 0
    let last = Date.now()
    const admission = waiting(() => { if (!ws.room) ws.close(1008, 'Room required') }, 14000)
    ws.on('pong', () => { ws.alive = true })
    ws.on('error', () => ws.terminate())
    const reject = message => {
      stats.rejected++
      send(ws, { type: 'error', message })
      if (++errors >= (ws.room ? 16 : 6)) ws.close(1008, 'Retry later')
    }
    ws.on('message', (bytes, binary) => {
      if (ws.readyState !== WebSocket.OPEN) return
      const now = Date.now()
      tokens = Math.min(132, tokens + (now - last) * 0.086)
      budget = Math.min(4194304, budget + (now - last) * 1048) - bytes.length
      last = now
      if (--tokens < 0 || budget < 0) {
        stats.throttled++
        return ws.close(1008, 'Too many updates')
      }
      if (binary) return reject('Text JSON only')
      if (ws.role !== 'host' && bytes.length > (ws.room ? 16384 : 512)) return reject('Request too large')
      let packet
      try { packet = JSON.parse(bytes.toString()) } catch { return reject('Invalid JSON') }
      if (!object(packet) || typeof packet.type !== 'string') return reject('Missing type')
      if (!ws.room) {
        if (packet.protocol !== PROTOCOL) return reject('Version mismatch')
        let room, role
        if (packet.type === 'host') {
          const code = allocate()
          if (!code) return reject('All rooms in use')
          room = { code, key: randomUUID() }
          rooms.set(code, room)
          role = 'host'
        } else {
          if (typeof packet.code !== 'string' || !/^\d{4}$/.test(packet.code)) return reject('Invalid room request')
          room = rooms.get(packet.code)
          if (!room) return reject(expired.has(packet.code) ? 'Room expired' : 'Room not found')
          if (packet.type === 'resume' && packet.key === room.key) {
            role = 'host'
            clearTimeout(room.timeout)
          } else if (packet.type === 'rejoin' && room.guestKey && packet.key === room.guestKey) {
            role = 'guest'
            clearTimeout(room.hold)
          } else if (packet.type === 'join') {
            if (!room.host) return reject('Host reconnecting')
            if (room.guest || room.guestKey) return reject('Room full')
            role = 'guest'
            room.guestKey = randomUUID()
          } else return reject('Invalid room request')
          if (['resume', 'rejoin'].includes(packet.type)) {
            stats.resumed++
            if (room[role]) {
              send(role === 'host' ? room.guest : room.host, { type: 'peer_left', waiting: true })
              room[role].terminate()
            }
          }
        }
        clearTimeout(admission)
        stats.accepted++
        room[role] = ws
        ws.role = role
        ws.room = room
        send(ws, { type: 'welcome', protocol: PROTOCOL, role, code: room.code, key: role === 'host' ? room.key : room.guestKey })
        if (room.guest && room.host) {
          send(room.host, { type: 'peer_joined' })
          send(room.guest, { type: 'peer_joined' })
        }
        return
      }
      if (ws.room[ws.role] !== ws) return ws.close(1008, 'Seat changed')
      if (packet.type === 'leave') {
        leave(ws, true)
        return ws.close(1000, 'Goodbye')
      }
      if (packet.type === 'beat') return send(ws, { type: 'beat_ok' })
      const host = ws.role === 'host'
      const peer = host ? ws.room.guest : ws.room.host
      if (!valid(packet, host)) return reject('Invalid packet for this seat')
      if (packet.type === 'action_rpc') packet.actor = 2
      if (peer?.bufferedAmount > 524288 && packet.type === 'player_state') return
      if (peer?.bufferedAmount > 4194304) return peer.close(1013, 'Reconnect for snapshot')
      send(peer, packet)
    })
    ws.on('close', (_code, reason) => {
      clearTimeout(admission)
      leave(ws, reason.toString() === 'Leave shop')
    })
  })
  const heartbeat = setInterval(() => {
    for (const [code, date] of expired) if (date < Date.now()) expired.delete(code)
    for (const ws of sockets.clients) {
      if (!ws.alive) ws.terminate()
      else if (ws.readyState === WebSocket.OPEN) {
        ws.alive = false
        ws.ping()
      }
    }
  }, 15000).unref()
  // No codes, keys, addresses, store data or personal details in the logs.
  const summary = () => ({ service, ...stats, rooms: rooms.size, sockets: sockets.clients.size })
  const diagnostics = process.env.LOG_STATS === '1' ? setInterval(() => console.log(JSON.stringify(summary())), 60000).unref() : null
  server.summary = summary
  server.shutdown = () => {
    if (ending) return
    ending = true
    for (const ws of sockets.clients) ws.close(1012, 'Service restart')
    waiting(() => { for (const ws of sockets.clients) ws.terminate() }, 2500)
    server.close()
  }
  server.on('close', () => {
    clearInterval(heartbeat)
    clearInterval(diagnostics)
    for (const room of rooms.values()) {
      clearTimeout(room.timeout)
      clearTimeout(room.hold)
    }
  })
  server.listen(port, address)
  return server
}
if (require.main === module) {
  const service = start().on('listening', () => console.log('Corner Market relay ready, protocol', PROTOCOL))
  process.once('SIGTERM', service.shutdown)
  process.once('SIGINT', service.shutdown)
}
module.exports = start
module.exports.protocol = PROTOCOL
