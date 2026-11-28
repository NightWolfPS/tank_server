'use strict';

const WebSocket = require('ws');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const HOST = '0.0.0.0';
const PORT = Number(process.env.PORT) || 8080;

const MATCH_DURATION_MS = 10 * 60 * 1000;
const MIN_ROOM_PLAYERS = 1;
const RECONNECT_GRACE_MS = 60 * 1000;
const PING_TIMEOUT_MS = 5 * 1000;

const MAX_MESSAGE_BYTES = 16 * 1024;
const STATE_INTERVAL_MS = 50;
const HIT_INTERVAL_MS = 20;
const SHOT_TTL_MS = 10000;
const MAX_SHOTS_PER_PLAYER = 128;
const RESPAWN_DELAY_MS = 1500;
const MATCH_ENDING_DELAY_MS = 3000;
const MAX_DAMAGE = 100;
const CHAT_MAX_LENGTH = 120;
const CHAT_INTERVAL_MS = 500;

// Central PvP combat tuning.
const BALANCE = {
    PENETRATION_FULL_DAMAGE_ANGLE_DEG: 7,
    PENETRATION_RICOCHET_ANGLE_DEG: 80,
    PENETRATION_MAX_CHANCE: 0.99,

    TANK_HITBOX_HALF_WIDTH: 36.5,
    TANK_HITBOX_HALF_HEIGHT: 40.0,

    CRITICAL_CHANCE: 0.15,
    CRITICAL_MAX_MULTIPLIER: 1.5,
    CRITICAL_MAX_ANGLE_DEG: 15,

    SLOW_CHANCE_POINT_BLANK: 0.12,
    SLOW_DURATION_SEC: 7,

    STUN_CHANCE_POINT_BLANK: 0.10,
    STUN_DURATION_SEC: 5,

    GUN_DAMAGE_CHANCE: 0.05,
    GUN_DAMAGE_RELOADS: 3,
    GUN_DAMAGE_RELOAD_PENALTY: 0.60,

    BURN_MAX_CHANCE: 0.15,
    BURN_MIN_CHANCE: 0.01,
    BURN_DURATION_SEC: 4,
    BURN_TICK_INTERVAL_SEC: 0.65,
    BURN_TICK_DAMAGE_MIN: 5,
    BURN_TICK_DAMAGE_MAX: 8
};

// Server-authoritative module catalog.
const MODULES_PATH = path.join(__dirname, 'modules.json');

function loadModuleCatalog() {
    let parsed;

    try {
        parsed = JSON.parse(fs.readFileSync(MODULES_PATH, 'utf8'));
    } catch (error) {
        throw new Error(`Unable to load modules.json: ${error.message}`);
    }

    if (!parsed ||
        typeof parsed !== 'object' ||
        !parsed.hulls ||
        !parsed.turrets ||
        typeof parsed.hulls !== 'object' ||
        typeof parsed.turrets !== 'object') {
        throw new Error('modules.json has an invalid structure');
    }

    for (const [id, hull] of Object.entries(parsed.hulls)) {
        if (!hull ||
            !isFinitePositive(hull.max_hp)) {
            throw new Error(`Invalid max_hp for hull "${id}" in modules.json`);
        }
    }

    for (const [id, turret] of Object.entries(parsed.turrets)) {
        const weapon = turret && turret.weapon;

        if (!weapon ||
            !isFiniteNonNegative(weapon.damage) ||
            !isFiniteNonNegative(weapon.min_damage) ||
            weapon.min_damage > weapon.damage ||
            !isFinitePositive(weapon.speed) ||
            !isFinitePositive(weapon.lifetime) ||
            !isFinitePositive(weapon.fire_cooldown) ||
            !Number.isInteger(weapon.projectiles_per_shot) ||
            weapon.projectiles_per_shot < 1) {
            throw new Error(`Invalid weapon profile for turret "${id}" in modules.json`);
        }
    }

    if (!parsed.hulls.light_hull || !parsed.turrets.tank_turret) {
        throw new Error('modules.json must define light_hull and tank_turret defaults');
    }

    return parsed;
}

function isFinitePositive(value) {
    return typeof value === 'number' &&
        Number.isFinite(value) &&
        value > 0;
}

function isFiniteNonNegative(value) {
    return typeof value === 'number' &&
        Number.isFinite(value) &&
        value >= 0;
}

const MODULES = loadModuleCatalog();
const VALID_HULL_IDS = new Set(Object.keys(MODULES.hulls));
const VALID_TURRET_IDS = new Set(Object.keys(MODULES.turrets));

// Number of spawn slots must match the number of spawn-point objects
// configured in the client map. No coordinates are stored on the server.
const MAPS_PATH = path.join(__dirname, 'maps.json');

function loadMapCatalog() {
    let parsed;
    try {
        parsed = JSON.parse(fs.readFileSync(MAPS_PATH, 'utf8'));
    } catch (error) {
        throw new Error(`Unable to load maps.json: ${error.message}`);
    }

    if (!parsed || !parsed.maps || typeof parsed.maps !== 'object') {
        throw new Error('maps.json must contain a maps object');
    }

    const entries = Object.entries(parsed.maps).filter(([id, map]) => {
        if (!map || map.enabled === false) return false;
        if (typeof map.scene !== 'string' || !map.scene.trim()) {
            throw new Error(`Map "${id}" must define a scene socket`);
        }
        if (typeof map.collection !== 'string' || !map.collection.endsWith('.collectionc')) {
            throw new Error(`Map "${id}" must define a compiled collection path`);
        }
        if (!Number.isInteger(map.max_players) || map.max_players < MIN_ROOM_PLAYERS) {
            throw new Error(`Map "${id}" max_players must be an integer >= ${MIN_ROOM_PLAYERS}`);
        }
        if (!Number.isInteger(map.spawn_points) || map.spawn_points < map.max_players) {
            throw new Error(`Map "${id}" spawn_points must be >= max_players`);
        }
        return true;
    });

    if (entries.length === 0) throw new Error('maps.json has no enabled maps');
    return new Map(entries.map(([id, map]) => [id, {
        id, name: (typeof map.name === 'string' && map.name.trim()) ? map.name.trim() : id,
        scene: map.scene, collection: map.collection, maxPlayers: map.max_players,
        spawnPoints: map.spawn_points
    }]));
}

const MAPS = loadMapCatalog();

const MAX_COORDINATE = 100000;
const MAX_ANGLE = 1000000;

function getHullMaxHp(hullId) {
    const hull = MODULES.hulls[hullId] || MODULES.hulls.light_hull;
    return hull.max_hp;
}

function getWeaponProfile(turretId) {
    const turret = MODULES.turrets[turretId] || MODULES.turrets.tank_turret;
    const weapon = turret.weapon;

    return {
        damage: weapon.damage,
        min_damage: weapon.min_damage,
        speed: weapon.speed,
        lifetime: weapon.lifetime,
        penetration: weapon.penetration === true
    };
}

const httpServer = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('Tank server is running');
});

const wss = new WebSocket.Server({
    server: httpServer,
    maxPayload: MAX_MESSAGE_BYTES
});

httpServer.listen(PORT, HOST, () => {
    console.log(`[SERVER] Listening on ${HOST}:${PORT}`);
});

// All connected WebSocket clients, including players in the menu.
const players = new Map();
const rooms = new Map();

// Registered server-approved projectiles. Keys include room identity.
const shots = new Map();
const shotKeys = new Map();

let nextPlayerId = 1;
let nextShotId = 1;
let nextPingId = 1;
let nextRoomId = 1;

// -----------------------------------------------------------------------------
// General helpers
// -----------------------------------------------------------------------------

function log(...args) {
    console.log('[SERVER]', ...args);
}

function isNumber(value) {
    return typeof value === 'number' &&
        Number.isFinite(value);
}

function normalizeNickname(value) {
    if (typeof value !== 'string') return null;

    const nickname = value
        .replace(/[\u0000-\u001F\u007F-\u009F]/g, '')
        .trim();
    const characters = [...nickname];

    if (characters.length < 3 || characters.length > 16) return null;
    return nickname;
}

function validCoordinate(value) {
    return isNumber(value) &&
        Math.abs(value) <= MAX_COORDINATE;
}

function validAngle(value) {
    return isNumber(value) &&
        Math.abs(value) <= MAX_ANGLE;
}

function isOpen(ws) {
    return ws && ws.readyState === WebSocket.OPEN;
}

function send(ws, payload) {
    if (!isOpen(ws)) return false;

    try {
        ws.send(JSON.stringify(payload));
        return true;
    } catch (error) {
        log('Send error:', error.message);
        return false;
    }
}

function sendError(ws, message) {
    send(ws, {
        type: 'error',
        message
    });
}

function getPlayer(ws) {
    if (!ws || !ws.playerId) return null;
    return players.get(ws.playerId) || null;
}

function isMatchPlayer(player) {
    if (!player || player.inBattle !== true || player.connected !== true) return false;
    const room = getPlayerRoom(player);
    return !!room && room.status === 'running';
}

function isAlive(player) {
    return !!player && player.lifeState === 'alive' && player.connected === true;
}

function hasPosition(player) {
    return !!player &&
        isNumber(player.x) &&
        isNumber(player.y);
}

function clamp(value, min, max) {
    return Math.max(min, Math.min(max, value));
}

function randomChance(chance) {
    return Math.random() < clamp(chance, 0, 1);
}

function resetPlayerPosition(player) {
    player.x = null;
    player.y = null;
    player.body_angle = 0;
    player.turret_angle = 0;
    player.state_seq = 0;
}

function publicPlayer(player) {
    return {
        id: player.id,
        nickname: player.nickname || player.id,
        x: player.x,
        y: player.y,
        body_angle: player.body_angle,
        turret_angle: player.turret_angle,

        hull_id: player.hull_id || 'light_hull',
        turret_id: player.turret_id || 'tank_turret',

        state_seq: player.state_seq,
        spawn_index: player.spawn_index,
        life_state: player.lifeState,
        in_battle: player.inBattle,
        hp: player.hp,
        max_hp: getHullMaxHp(player.hull_id),
        score: player.score,
        damage_dealt: player.damageDealt,
        ping: player.ping,
        kills: player.kills,
        deaths: player.deaths,
        connected: player.connected === true
    };
}

function getRoom(roomId) {
    return typeof roomId === 'string' ? rooms.get(roomId) || null : null;
}

function getPlayerRoom(player) {
    return player && player.roomId ? getRoom(player.roomId) : null;
}

function inferRoomId(payload, exceptPlayerId) {
    if (exceptPlayerId && players.has(exceptPlayerId)) {
        return players.get(exceptPlayerId).roomId || null;
    }
    const ids = [payload && payload.player_id, payload && payload.target_player_id,
        payload && payload.victim_id, payload && payload.killer_id];
    for (const id of ids) {
        const player = typeof id === 'string' ? players.get(id) : null;
        if (player && player.roomId) return player.roomId;
    }
    return null;
}

function broadcastToMatch(payload, exceptPlayerId = null, roomId = null) {
    roomId = roomId || inferRoomId(payload, exceptPlayerId);
    const room = getRoom(roomId);
    if (!room) return 0;
    const encoded = JSON.stringify(payload);
    let sent = 0;

    for (const playerId of room.players) {
        const player = players.get(playerId);
        if (!player || player.id === exceptPlayerId || !player.connected) continue;
        if (!isOpen(player.ws)) continue;
        try {
            player.ws.send(encoded);
            sent++;
        } catch (error) {
            log('Match broadcast error:', error.message);
        }
    }
    return sent;
}

function getMatchPlayers(exceptPlayerId = null, roomId = null) {
    roomId = roomId || (exceptPlayerId && players.get(exceptPlayerId)?.roomId);
    const room = getRoom(roomId);
    if (!room) return [];
    return [...room.players]
        .map(id => players.get(id))
        .filter(player => player && player.inBattle && player.id !== exceptPlayerId);
}

function countMatchPlayers(roomId) {
    const room = getRoom(roomId);
    return room ? room.players.size : 0;
}

function getAvailableSpawnIndex(roomId) {
    const room = getRoom(roomId);
    if (!room) return -1;
    const occupied = new Set();
    for (const playerId of room.players) {
        const player = players.get(playerId);
        if (player && Number.isInteger(player.spawn_index)) occupied.add(player.spawn_index);
    }
    const available = [];
    for (let i = 0; i < room.map.spawnPoints; i++) {
        if (!occupied.has(i)) available.push(i);
    }
    return available.length ? available[Math.floor(Math.random() * available.length)] : -1;
}

function chooseRandomMap() {
    const available = [...MAPS.values()];
    return available[Math.floor(Math.random() * available.length)];
}

function createRoom() {
    const map = chooseRandomMap();
    const id = `ROOM_${String(nextRoomId++).padStart(4, '0')}`;
    const room = {
        id, map, status: 'waiting', players: new Set(),
        createdAt: Date.now(), startedAt: null, endsAt: null,
        shots: new Map(), shotKeys: new Map(), finishTimer: null, endingTimer: null
    };
    rooms.set(id, room);
    log(`Created ${id} on map ${map.id} (${map.maxPlayers} slots)`);
    return room;
}

function findRoomForPlayer() {
    const running = [...rooms.values()]
        .filter(room => room.status === 'running' && room.players.size < room.map.maxPlayers)
        .sort((a, b) => a.createdAt - b.createdAt);
    if (running.length) return running[0];

    const waiting = [...rooms.values()]
        .filter(room => room.status === 'waiting' && room.players.size < room.map.maxPlayers)
        .sort((a, b) => a.createdAt - b.createdAt);
    if (waiting.length) return waiting[0];

    return createRoom();
}

function roomSnapshot(room) {
    return {
        room_id: room.id, map_id: room.map.id, map_name: room.map.name,
        scene: room.map.scene, collection: room.map.collection,
        max_players: room.map.maxPlayers,
        players_count: room.players.size,
        queue_count: room.players.size,
        status: room.status, started_at: room.startedAt, ends_at: room.endsAt,
        remaining_ms: room.status === 'running' ? Math.max(0, room.endsAt - Date.now()) : null
    };
}

function countConnectedRoomPlayers(room) {
    if (!room) return 0;
    let count = 0;
    for (const playerId of room.players) {
        const player = players.get(playerId);
        if (player && player.connected) count++;
    }
    return count;
}

function startRoom(room) {
    if (!room || room.status !== 'waiting' || countConnectedRoomPlayers(room) < MIN_ROOM_PLAYERS) return;
    const now = Date.now();
    room.status = 'running';
    room.startedAt = now;
    room.endsAt = now + MATCH_DURATION_MS;
    room.finishTimer = setTimeout(() => beginMatchEnding(room.id), MATCH_DURATION_MS);
    room.finishTimer.unref?.();
    broadcastToMatch({ type: 'match_started', ...roomSnapshot(room) }, null, room.id);
    for (const playerId of room.players) {
        const player = players.get(playerId);
        if (player) broadcastToMatch({ type: 'player_joined', player: publicPlayer(player) }, null, room.id);
    }
    log(`${room.id} started on ${room.map.id}: ${room.players.size}/${room.map.maxPlayers}`);
}

function removeShotsInRoom(roomId) {
    for (const [shotId, shot] of shots) {
        if (shot.roomId === roomId) {
            shots.delete(shotId);
            shotKeys.delete(shot.key);
        }
    }
}

function beginMatchEnding(roomId) {
    const room = getRoom(roomId);
    if (!room || room.status !== 'running') return;

    room.status = 'ending';
    room.endingStartedAt = Date.now();

    // Freeze gameplay authoritatively before clients display the end banner.
    for (const playerId of room.players) {
        const player = players.get(playerId);
        if (player) {
            player.burn = null;
            player.lifeState = player.lifeState === 'alive' ? 'inactive' : player.lifeState;
        }
    }
    removeShotsInRoom(roomId);
    room.shots.clear();
    room.shotKeys.clear();

    broadcastToMatch({
        type: 'match_ending',
        ...roomSnapshot(room),
        duration_ms: MATCH_ENDING_DELAY_MS
    }, null, room.id);

    room.endingTimer = setTimeout(() => finishRoom(roomId), MATCH_ENDING_DELAY_MS);
    room.endingTimer.unref?.();
    log(`${room.id} entering ${MATCH_ENDING_DELAY_MS}ms ending phase`);
}

function finishRoom(roomId) {
    const room = getRoom(roomId);
    if (!room || room.status !== 'ending') return;
    room.status = 'finished';
    // Use room membership as the source of truth here. During the ending phase
    // players are frozen, and their inBattle flag must not decide whether their
    // final score is included in the results.
    const results = [...room.players]
        .map(playerId => players.get(playerId))
        .filter(player => player)
        .sort((a, b) => (b.score || 0) - (a.score || 0)
            || (b.kills || 0) - (a.kills || 0)
            || (a.deaths || 0) - (b.deaths || 0))
        .map(player => ({
            id: player.id,
            nickname: player.nickname || player.id,
            score: Number(player.score) || 0,
            kills: Number(player.kills) || 0,
            deaths: Number(player.deaths) || 0,
            damage_dealt: Number(player.damageDealt) || 0
        }));

    const delivered = broadcastToMatch({
        type: 'match_finished',
        ...roomSnapshot(room),
        results
    }, null, room.id);

    log(`${room.id} finished; results=${results.length}; delivered=${delivered}`);
    for (const playerId of [...room.players]) {
        const player = players.get(playerId);
        if (!player) continue;
        player.inBattle = false;
        player.roomId = null;
        player.spawn_index = null;
        player.lifeState = 'inactive';
        player.burn = null;
        player.score = 0;
        player.damageDealt = 0;
        player.kills = 0;
        player.deaths = 0;
        player.hp = getHullMaxHp(player.hull_id);
        resetPlayerPosition(player);
    }
    removeShotsInRoom(roomId);
    room.players.clear();
    room.shots.clear();
    room.shotKeys.clear();
    setTimeout(() => rooms.delete(roomId), 5000).unref?.();
}

function broadcastScoreboard(roomId) {
    const room = getRoom(roomId);
    if (!room) return;
    const list = getMatchPlayers(null, roomId)
        .sort((a, b) => b.score - a.score || b.kills - a.kills || a.deaths - b.deaths)
        .map(player => ({
            id: player.id, nickname: player.nickname || player.id,
            score: player.score, damage_dealt: player.damageDealt,
            ping: player.ping, kills: player.kills, deaths: player.deaths,
            life_state: player.lifeState, connected: player.connected === true
        }));
    broadcastToMatch({ type: 'scoreboard', players: list, ...roomSnapshot(room) }, null, roomId);
}

// -----------------------------------------------------------------------------
// Projectile profile validation
// -----------------------------------------------------------------------------

function createProjectileProfile(player) {
    if (!player || !VALID_TURRET_IDS.has(player.turret_id)) {
        return null;
    }

    // The client never supplies authoritative projectile statistics.
    // Copy the profile so an already-fired projectile keeps its values.
    return { ...getWeaponProfile(player.turret_id) };
}

// -----------------------------------------------------------------------------
// Match chat
// -----------------------------------------------------------------------------

function handleChatMessage(ws, message) {
    const player = getPlayer(ws);

    if (!isMatchPlayer(player)) {
        send(ws, {
            type: 'chat_rejected',
            reason: 'not_in_battle'
        });
        return;
    }

    if (typeof message.text !== 'string') {
        send(ws, {
            type: 'chat_rejected',
            reason: 'invalid_message'
        });
        return;
    }

    const text = message.text
        .replace(/[\u0000-\u001F\u007F-\u009F]/g, '')
        .trim();

    if (!text) {
        send(ws, {
            type: 'chat_rejected',
            reason: 'empty_message'
        });
        return;
    }

    const characters = [...text];

    if (characters.length > CHAT_MAX_LENGTH) {
        send(ws, {
            type: 'chat_rejected',
            reason: 'message_too_long'
        });
        return;
    }

    const now = Date.now();

    if (now - player.lastChatAt < CHAT_INTERVAL_MS) {
        send(ws, {
            type: 'chat_rejected',
            reason: 'rate_limited'
        });
        return;
    }

    player.lastChatAt = now;

    broadcastToMatch({
        type: 'chat_message',
        player_id: player.id,
        nickname: player.nickname || player.id,
        text,
        timestamp: now
    });

    log(`CHAT ${player.id}: ${text}`);
}

// -----------------------------------------------------------------------------
// Match lifecycle
// -----------------------------------------------------------------------------

function removeShotsOwnedBy(playerId, roomId = null) {
    for (const [shotId, shot] of shots) {
        if (shot.ownerId === playerId && (!roomId || shot.roomId === roomId)) {
            shots.delete(shotId);
            shotKeys.delete(shot.key);
        }
    }
}

function clearBurnsOwnedBy(playerId, roomId = null) {
    for (const target of players.values()) {
        if (roomId && target.roomId !== roomId) continue;
        if (target.burn && target.burn.ownerId === playerId) {
            target.burn = null;
            if (target.inBattle && target.connected) {
                send(target.ws, { type: 'status_effect_expired',
                    target_player_id: target.id, effect: 'burn' });
            }
        }
    }
}

function sendMatchAssignment(ws, player, room) {
    send(ws, {
        type: 'match_found',
        ...roomSnapshot(room),
        player_id: player.id,
        nickname: player.nickname || player.id,
        spawn_index: player.spawn_index
    });
}

function sendBattleInitialization(ws, player, room) {
    send(ws, {
        type: 'enter_battle_accepted',
        ...roomSnapshot(room),
        player_id: player.id,
        nickname: player.nickname || player.id,
        spawn_index: player.spawn_index,
        self_state: {
            x: player.x, y: player.y,
            body_angle: player.body_angle, turret_angle: player.turret_angle,
            hp: player.hp, max_hp: getHullMaxHp(player.hull_id),
            hull_id: player.hull_id, turret_id: player.turret_id,
            life_state: player.lifeState,
            burn: player.burn ? {
                remaining_ms: Math.max(0, player.burn.endsAt - Date.now()),
                tick_damage: player.burn.tickDamage,
                owner_id: player.burn.ownerId
            } : null
        },
        players: getMatchPlayers(player.id, room.id).map(publicPlayer)
    });
}

function enterBattle(ws, message = {}) {
    const player = getPlayer(ws);
    if (!player) return;

    if (player.inBattle && player.roomId) {
        const existingRoom = getRoom(player.roomId);
        if (existingRoom) {
            sendMatchAssignment(ws, player, existingRoom);
            return;
        }
    }

    const nickname = normalizeNickname(message.nickname);
    if (!nickname) {
        send(ws, { type: 'enter_battle_rejected', reason: 'invalid_nickname' });
        return;
    }

    const hullId = message.hull_id === undefined ? 'light_hull' : message.hull_id;
    const turretId = message.turret_id === undefined ? 'tank_turret' : message.turret_id;
    if (typeof hullId !== 'string' || !VALID_HULL_IDS.has(hullId) ||
        typeof turretId !== 'string' || !VALID_TURRET_IDS.has(turretId)) {
        send(ws, { type: 'enter_battle_rejected', reason: 'invalid_loadout' });
        return;
    }

    const room = findRoomForPlayer();
    const joiningRunningRoom = room.status === 'running';
    const spawnIndex = getAvailableSpawnIndex(room.id);
    if (spawnIndex < 0) {
        send(ws, { type: 'enter_battle_rejected', reason: 'no_spawn_available' });
        return;
    }

    player.nickname = nickname;
    player.hull_id = hullId;
    player.turret_id = turretId;
    player.inBattle = true;
    player.roomId = room.id;
    player.spawn_index = spawnIndex;
    player.connected = true;
    player.disconnectedAt = null;
    player.lifeState = 'alive';
    player.hp = getHullMaxHp(player.hull_id);
    player.burn = null;
    player.lastStateAt = 0;
    player.lastShotAt = 0;
    player.lastHitAt = 0;
    player.deathAt = null;
    player.inactiveAt = null;
    resetPlayerPosition(player);
    room.players.add(player.id);

    if (room.status === 'waiting' && room.players.size >= MIN_ROOM_PLAYERS) {
        startRoom(room);
    }

    sendMatchAssignment(ws, player, room);
    if (joiningRunningRoom) {
        broadcastToMatch({ type: 'player_joined', player: publicPlayer(player) }, null, room.id);
    }
    broadcastScoreboard(room.id);

    log(`Player ${player.id} assigned to ${room.id} (${room.map.id}), ` +
        `${room.players.size}/${room.map.maxPlayers}, status=${room.status}`);
}

function leaveBattle(ws, reason = 'left_battle') {
    const player = getPlayer(ws);
    if (!player) return;
    if (!player.inBattle || !player.roomId) {
        send(ws, { type: 'leave_battle_accepted' });
        return;
    }

    const playerId = player.id;
    const room = getRoom(player.roomId);
    const roomId = player.roomId;

    if (room) room.players.delete(playerId);
    player.inBattle = false;
    player.roomId = null;
    player.lifeState = 'inactive';
    player.inactiveAt = null;
    player.deathAt = null;
    player.burn = null;
    player.score = 0;
    player.damageDealt = 0;
    player.kills = 0;
    player.deaths = 0;
    player.spawn_index = null;
    resetPlayerPosition(player);

    removeShotsOwnedBy(playerId, roomId);
    clearBurnsOwnedBy(playerId, roomId);

    if (room) {
        if (room.status === 'running') {
            broadcastToMatch({ type: 'player_left', player_id: playerId,
                nickname: player.nickname || player.id, reason }, null, roomId);
        }
        broadcastScoreboard(roomId);
        if (room.players.size === 0) {
            if (room.finishTimer) clearTimeout(room.finishTimer);
            if (room.endingTimer) clearTimeout(room.endingTimer);
            removeShotsInRoom(roomId);
            rooms.delete(roomId);
            log(`${roomId} removed because it became empty`);
        }
    }

    send(ws, { type: 'leave_battle_accepted' });
    log(`Player left battle: ${playerId}, room=${roomId}`);
}

function countPlayerShots(playerId, roomId) {
    let count = 0;

    for (const shot of shots.values()) {
        if (shot.ownerId === playerId && shot.roomId === roomId) count++;
    }

    return count;
}

function pruneShots() {
    const now = Date.now();

    for (const [shotId, shot] of shots) {
        if (now - shot.createdAt > SHOT_TTL_MS) {
            shots.delete(shotId);
            shotKeys.delete(shot.key);
        }
    }
}

function registerShot(ws, message) {
    const player = getPlayer(ws);

    if (!isMatchPlayer(player)) {
        send(ws, {
            type: 'shot_rejected',
            client_shot_id: message.shot_id || '',
            reason: 'not_in_battle'
        });
        return;
    }

    if (!isAlive(player) || !hasPosition(player)) {
        send(ws, {
            type: 'shot_rejected',
            client_shot_id: message.shot_id || '',
            reason: 'player_not_alive'
        });
        return;
    }

    const now = Date.now();

    const weapon = MODULES.turrets[player.turret_id]?.weapon;

    if (!weapon) {
        send(ws, {
            type: 'shot_rejected',
            client_shot_id: message.shot_id || '',
            reason: 'invalid_turret'
        });
        return;
    }

    const shotIntervalMs = weapon.fire_cooldown * 1000;

    if (now - player.lastShotAt < shotIntervalMs) {
        send(ws, {
            type: 'shot_rejected',
            client_shot_id: message.shot_id || '',
            reason: 'rate_limited'
        });
        return;
    }

    const clientShotId = message.shot_id;

    if (typeof clientShotId !== 'string' ||
        clientShotId.length < 1 ||
        clientShotId.length > 128) {
        send(ws, {
            type: 'shot_rejected',
            client_shot_id: '',
            reason: 'invalid_shot_id'
        });
        return;
    }

    if (!validCoordinate(message.x) ||
        !validCoordinate(message.y) ||
        !validCoordinate(message.z) ||
        !validAngle(message.angle)) {
        send(ws, {
            type: 'shot_rejected',
            client_shot_id: clientShotId,
            reason: 'invalid_coordinates'
        });
        return;
    }

    // Validate the projectile profile before registering the shot.
    const projectileProfile = createProjectileProfile(player);

    if (!projectileProfile) {
        send(ws, {
            type: 'shot_rejected',
            client_shot_id: clientShotId,
            reason: 'invalid_projectile_profile'
        });
        return;
    }

    const key = `${player.roomId}:${player.id}:${clientShotId}`;

    if (shotKeys.has(key)) {
        send(ws, {
            type: 'shot_rejected',
            client_shot_id: clientShotId,
            reason: 'duplicate_shot_id'
        });
        return;
    }

    pruneShots();

    if (countPlayerShots(player.id, player.roomId) >= MAX_SHOTS_PER_PLAYER) {
        send(ws, {
            type: 'shot_rejected',
            client_shot_id: clientShotId,
            reason: 'too_many_active_shots'
        });
        return;
    }

    player.lastShotAt = now;

    const shotId = `shot_${nextShotId++}`;

    const shot = {
        id: shotId,
        key,
        clientShotId,
        ownerId: player.id,
        roomId: player.roomId,

        x: message.x,
        y: message.y,
        z: message.z,
        angle: message.angle,

        // Immutable projectile profile for this registered shot.
        projectile: projectileProfile,

        createdAt: now,
        hitTargets: new Set()
    };

    shots.set(shotId, shot);
    shotKeys.set(key, shotId);

    send(ws, {
        type: 'shot_registered',
        client_shot_id: clientShotId,
        shot_id: shotId
    });

    broadcastToMatch({
        type: 'shot',
        player_id: player.id,
        shot_id: shotId,
        x: shot.x,
        y: shot.y,
        z: shot.z,
        angle: shot.angle,

        // Remote clients receive the same projectile profile.
        projectile: shot.projectile
    }, player.id);
}

// -----------------------------------------------------------------------------
// Server-authoritative penetration, damage and status effects
// -----------------------------------------------------------------------------

function getImpactAngleDeg(shot, target, hitX, hitY) {
    if (
        !isNumber(target.x) ||
        !isNumber(target.y) ||
        !isNumber(hitX) ||
        !isNumber(hitY)
    ) {
        const difference = Math.atan2(
            Math.sin(shot.angle - (target.body_angle || 0)),
            Math.cos(shot.angle - (target.body_angle || 0))
        );

        const angle = Math.abs(difference) * 180 / Math.PI;

        return clamp(
            Math.abs(180 - angle),
            0,
            90
        );
    }

    const dx = hitX - target.x;
    const dy = hitY - target.y;
    const bodyAngle = target.body_angle || 0;

    const cos = Math.cos(bodyAngle);
    const sin = Math.sin(bodyAngle);

    const localX = dx * cos + dy * sin;
    const localY = -dx * sin + dy * cos;

    const distanceToXSide = Math.abs(
        BALANCE.TANK_HITBOX_HALF_WIDTH - Math.abs(localX)
    );

    const distanceToYSide = Math.abs(
        BALANCE.TANK_HITBOX_HALF_HEIGHT - Math.abs(localY)
    );

    let sideNormalAngle;

    if (distanceToXSide < distanceToYSide) {
        sideNormalAngle = bodyAngle +
            (localX >= 0 ? 0 : Math.PI);
    } else {
        sideNormalAngle = bodyAngle +
            (localY >= 0 ? Math.PI / 2 : -Math.PI / 2);
    }

    const incomingAngle = sideNormalAngle + Math.PI;

    const difference = Math.atan2(
        Math.sin(shot.angle - incomingAngle),
        Math.cos(shot.angle - incomingAngle)
    );

    return clamp(
        Math.abs(difference) * 180 / Math.PI,
        0,
        90
    );
}

function getPenetrationChance(angleDeg) {
    if (angleDeg >= BALANCE.PENETRATION_RICOCHET_ANGLE_DEG) {
        return 0;
    }

    if (angleDeg <= BALANCE.PENETRATION_FULL_DAMAGE_ANGLE_DEG) {
        return BALANCE.PENETRATION_MAX_CHANCE;
    }

    const progress =
        (angleDeg - BALANCE.PENETRATION_FULL_DAMAGE_ANGLE_DEG) /
        (BALANCE.PENETRATION_RICOCHET_ANGLE_DEG -
            BALANCE.PENETRATION_FULL_DAMAGE_ANGLE_DEG);

    return BALANCE.PENETRATION_MAX_CHANCE * (1 - progress);
}

function getAngleDamageMultiplier(angleDeg) {
    if (angleDeg >= BALANCE.PENETRATION_RICOCHET_ANGLE_DEG) {
        return 0;
    }

    if (angleDeg <= BALANCE.PENETRATION_FULL_DAMAGE_ANGLE_DEG) {
        return 1;
    }

    const progress =
        (angleDeg - BALANCE.PENETRATION_FULL_DAMAGE_ANGLE_DEG) /
        (BALANCE.PENETRATION_RICOCHET_ANGLE_DEG -
            BALANCE.PENETRATION_FULL_DAMAGE_ANGLE_DEG);

    return 1 - progress;
}

function calculateBaseDamage(shot, now) {
    const profile = shot.projectile;

    const elapsed = Math.max(
        0,
        (now - shot.createdAt) / 1000
    );

    const progress = clamp(
        elapsed / profile.lifetime,
        0,
        1
    );

    return Math.max(
        0,
        Math.round(
            profile.damage +
            (profile.min_damage - profile.damage) * progress
        )
    );
}

function broadcastKill(killerId, target, shotId, now) {
    if (!target ||
        !target.inBattle ||
        target.lifeState !== 'alive') {
        return false;
    }

    target.lifeState = 'dead';
    target.deathAt = now;
    target.inactiveAt = null;
    target.deaths++;
    target.burn = null;

    const possibleKiller = typeof killerId === 'string'
        ? players.get(killerId)
        : null;

    const killer = possibleKiller &&
        possibleKiller.inBattle &&
        possibleKiller.connected &&
        possibleKiller.id !== target.id
        ? possibleKiller
        : null;

    if (killer) {
        killer.kills++;
        killer.score += 10;
    }

    broadcastToMatch({
        type: 'kill_feed',
        killer_id: killer ? killer.id : 'WORLD',
        killer_nickname: killer ? (killer.nickname || killer.id) : 'WORLD',
        victim_id: target.id,
        victim_nickname: target.nickname || target.id,
        shot_id: shotId || ''
    });

    broadcastToMatch({
        type: 'player_killed',
        killer_id: killer ? killer.id : 'WORLD',
        killer_nickname: killer ? (killer.nickname || killer.id) : 'WORLD',
        victim_id: target.id,
        victim_nickname: target.nickname || target.id,
        shot_id: shotId || ''
    });

    broadcastScoreboard(target.roomId);

    log(
        `${killer ? killer.id : 'WORLD'} killed ${target.id}` +
        `${shotId ? ` with ${shotId}` : ' with burn'}`
    );

    return true;
}

function applyBurnTick(target, now) {
    const burn = target.burn;

    if (!target.connected) return;
    if (!burn || !target.inBattle || target.lifeState !== 'alive') {
        target.burn = null;
        return;
    }

    if (now >= burn.endsAt) {
        target.burn = null;

        send(target.ws, {
            type: 'status_effect_expired',
            target_player_id: target.id,
            effect: 'burn'
        });

        return;
    }

    if (now < burn.nextTickAt) return;

    burn.nextTickAt =
        now + BALANCE.BURN_TICK_INTERVAL_SEC * 1000;

    const damage =
        BALANCE.BURN_TICK_DAMAGE_MIN +
        Math.floor(
            Math.random() *
            (BALANCE.BURN_TICK_DAMAGE_MAX -
                BALANCE.BURN_TICK_DAMAGE_MIN + 1)
        );

    const actualDamage = Math.min(damage, target.hp);

    target.hp = Math.max(0, target.hp - actualDamage);

    const burnOwner = players.get(burn.ownerId);

    if (burnOwner &&
        burnOwner.inBattle &&
        burnOwner.connected &&
        burnOwner.id !== target.id) {
        burnOwner.damageDealt += actualDamage;
    }

    broadcastToMatch({
        type: 'status_damage',
        target_player_id: target.id,
        killer_id: burn.ownerId || '',
        damage: actualDamage,
        hp: target.hp,
        max_hp: getHullMaxHp(target.hull_id),
        effect: 'burn'
    });

    if (target.hp <= 0 && target.lifeState === 'alive') {
        broadcastKill(burn.ownerId, target, burn.shotId, now);
        target.burn = null;
    } else {
        broadcastScoreboard(target.roomId);
    }
}

// -----------------------------------------------------------------------------
// Hit validation and damage application
// -----------------------------------------------------------------------------

function registerHit(ws, message) {
    const shooter = getPlayer(ws);

    if (!isMatchPlayer(shooter)) {
        send(ws, {
            type: 'hit_rejected',
            client_shot_id: message.shot_id || '',
            reason: 'not_in_battle'
        });
        return;
    }

    const clientShotId = message.shot_id;

    if (typeof clientShotId !== 'string' ||
        clientShotId.length < 1 ||
        clientShotId.length > 128) {
        send(ws, {
            type: 'hit_rejected',
            reason: 'invalid_shot_id'
        });
        return;
    }

    const key = `${shooter.roomId}:${shooter.id}:${clientShotId}`;
    const serverShotId = shotKeys.get(key);
    const shot = serverShotId ? shots.get(serverShotId) : null;

    if (!shot || shot.ownerId !== shooter.id) {
        send(ws, {
            type: 'hit_rejected',
            client_shot_id: clientShotId,
            reason: 'unknown_shot'
        });
        return;
    }

    const now = Date.now();
    const shotAge = now - shot.createdAt;

    if (shotAge > SHOT_TTL_MS) {
        send(ws, {
            type: 'hit_rejected',
            client_shot_id: clientShotId,
            reason: 'shot_expired'
        });
        return;
    }

    if (shotAge >
        shot.projectile.lifetime * 1000 + 250) {
        send(ws, {
            type: 'hit_rejected',
            client_shot_id: clientShotId,
            reason: 'projectile_lifetime_exceeded'
        });
        return;
    }

    const targetId = message.target_player_id;

    const target = typeof targetId === 'string'
        ? players.get(targetId)
        : null;

    if (!target ||
        !target.inBattle ||
        !target.connected ||
        target.roomId !== shooter.roomId ||
        target.id === shooter.id ||
        !isAlive(target)) {
        send(ws, {
            type: 'hit_rejected',
            client_shot_id: clientShotId,
            reason: 'invalid_target'
        });
        return;
    }

    if (shot.hitTargets.has(target.id)) {
        send(ws, {
            type: 'hit_rejected',
            client_shot_id: clientShotId,
            reason: 'duplicate_target_hit'
        });
        return;
    }

    if (now - shooter.lastHitAt < HIT_INTERVAL_MS) {
        send(ws, {
            type: 'hit_rejected',
            client_shot_id: clientShotId,
            reason: 'rate_limited'
        });
        return;
    }

    if (!validCoordinate(message.x) ||
        !validCoordinate(message.y)) {
        send(ws, {
            type: 'hit_rejected',
            client_shot_id: clientShotId,
            reason: 'invalid_hit_data'
        });
        return;
    }

    shooter.lastHitAt = now;
    shot.hitTargets.add(target.id);

    // Damage comes from the projectile profile stored at shot registration.
    let damage = calculateBaseDamage(shot, now);

    // Gauss damage halves per already-registered tank hit.
    if (shot.projectile.penetration === true) {
        damage = Math.floor(damage / (2 ** shot.hitTargets.size));
    }

    const impactAngleDeg = getImpactAngleDeg(
        shot,
        target,
        message.x,
        message.y
    );

    const penetrationChance =
        getPenetrationChance(impactAngleDeg);

    const angleDamageMultiplier =
        getAngleDamageMultiplier(impactAngleDeg);

    const ricochet =
        impactAngleDeg >= BALANCE.PENETRATION_RICOCHET_ANGLE_DEG ||
        !randomChance(penetrationChance);

    const flightProgress = clamp(
        ((now - shot.createdAt) / 1000) /
            shot.projectile.lifetime,
        0,
        1
    );

    const distanceFactor = 1 - flightProgress;

    const effects = {
        critical: false,
        slow_duration: 0,
        stun_duration: 0,
        gun_damage_reloads: 0,
        burn_duration: 0
    };

    if (!ricochet &&
        impactAngleDeg <= BALANCE.CRITICAL_MAX_ANGLE_DEG &&
        randomChance(BALANCE.CRITICAL_CHANCE)) {
        damage = Math.round(
            damage * (
                1 + (BALANCE.CRITICAL_MAX_MULTIPLIER - 1) *
                    distanceFactor
            )
        );

        effects.critical = true;
    }

    if (!ricochet &&
        randomChance(
            BALANCE.SLOW_CHANCE_POINT_BLANK * distanceFactor
        )) {
        effects.slow_duration = BALANCE.SLOW_DURATION_SEC;
    }

    if (!ricochet &&
        randomChance(
            BALANCE.STUN_CHANCE_POINT_BLANK * distanceFactor
        )) {
        effects.stun_duration = BALANCE.STUN_DURATION_SEC;
    }

    if (!ricochet &&
        randomChance(BALANCE.GUN_DAMAGE_CHANCE)) {
        effects.gun_damage_reloads =
            BALANCE.GUN_DAMAGE_RELOADS;
    }

    const angle = clamp(impactAngleDeg, 0, 90);

    const burnChance =
        BALANCE.BURN_MIN_CHANCE +
        (BALANCE.BURN_MAX_CHANCE - BALANCE.BURN_MIN_CHANCE) *
            Math.sin(angle * Math.PI / 90);

    if (!ricochet && randomChance(burnChance)) {
        effects.burn_duration = BALANCE.BURN_DURATION_SEC;

        target.burn = {
            ownerId: shooter.id,
            shotId: shot.id,
            endsAt: now + BALANCE.BURN_DURATION_SEC * 1000,
            nextTickAt:
                now + BALANCE.BURN_TICK_INTERVAL_SEC * 1000
        };
    }

    log(
        `HIT DEBUG: ${shooter.id} -> ${target.id}`,
        `shot=${shot.id}`,
        `base=${calculateBaseDamage(shot, now)}`,
        `angle=${impactAngleDeg.toFixed(1)}deg`,
        `penetration=${(penetrationChance * 100).toFixed(1)}%`,
        `multiplier=${angleDamageMultiplier.toFixed(2)}`,
        `ricochet=${ricochet}`,
        `shotAngle=${shot.angle.toFixed(3)}`,
        `bodyAngle=${(target.body_angle || 0).toFixed(3)}`
    );

    damage = ricochet
        ? 0
        : Math.floor(damage * angleDamageMultiplier);

    damage = clamp(damage, 0, MAX_DAMAGE);

    const actualDamage = Math.min(damage, target.hp);

    target.hp = Math.max(0, target.hp - actualDamage);

    // Award a point only when the projectile actually deals damage.
if (actualDamage > 0) {
    shooter.score += 1;
    shooter.damageDealt += actualDamage;
}

    broadcastToMatch({
        type: 'projectile_hit',
        player_id: shooter.id,
        target_player_id: target.id,
        shot_id: shot.id,
        damage: actualDamage,
        penetration_chance: Math.round(penetrationChance * 100),
        ricochet,
        angle_damage_multiplier:
            Math.round(angleDamageMultiplier * 100),
        hp: target.hp,
        max_hp: getHullMaxHp(target.hull_id),
        x: message.x,
        y: message.y,
        effects,
        impact_angle_deg: Math.round(impactAngleDeg)
    });

    if (target.hp <= 0 && target.lifeState === 'alive') {
        broadcastKill(shooter.id, target, shot.id, now);
    } else {
        broadcastScoreboard(shooter.roomId);
    }
}

// -----------------------------------------------------------------------------
// Position synchronization
// -----------------------------------------------------------------------------

function handleState(ws, message) {
    const player = getPlayer(ws);

    if (!isMatchPlayer(player)) {
        send(ws, {
            type: 'state_rejected',
            reason: 'not_in_battle'
        });
        return;
    }

    if (!isAlive(player)) {
        send(ws, {
            type: 'state_rejected',
            reason: 'player_not_alive'
        });
        return;
    }

    if (!validCoordinate(message.x) ||
        !validCoordinate(message.y) ||
        !validAngle(message.body_angle) ||
        !validAngle(message.turret_angle)) {
        send(ws, {
            type: 'state_rejected',
            reason: 'invalid_state'
        });
        return;
    }

    const now = Date.now();

    if (now - player.lastStateAt < STATE_INTERVAL_MS - 5) {
        return;
    }

    player.lastStateAt = now;

    player.x = message.x;
    player.y = message.y;
    player.body_angle = message.body_angle;
    player.turret_angle = message.turret_angle;

    // Loadout is fixed by the enter_battle message. Do not let stale or
    // delayed movement-state packets overwrite the selected hull/turret.

    player.state_seq++;

    broadcastToMatch({
        type: 'state',
        player_id: player.id,
        nickname: player.nickname || player.id,
        x: player.x,
        y: player.y,
        body_angle: player.body_angle,
        turret_angle: player.turret_angle,
        hull_id: player.hull_id || 'light_hull',
        turret_id: player.turret_id || 'tank_turret',
        hp: player.hp,
        max_hp: getHullMaxHp(player.hull_id),
        state_seq: player.state_seq
    }, player.id);
}

// -----------------------------------------------------------------------------
// Death, inactivity and respawn
// -----------------------------------------------------------------------------

function setInactive(player, reason = 'inactive') {
    if (!player || !player.inBattle) return;

    if (player.lifeState === 'inactive' ||
        player.lifeState === 'dead') return;

    player.lifeState = 'inactive';
    player.inactiveAt = Date.now();

    resetPlayerPosition(player);

    broadcastToMatch({
        type: 'player_inactive',
        player_id: player.id,
        reason
    }, player.id);

    broadcastScoreboard(player.roomId);
}

function requestRespawn(ws) {
    const player = getPlayer(ws);

    if (!isMatchPlayer(player)) {
        send(ws, {
            type: 'respawn_rejected',
            reason: 'not_in_battle'
        });
        return;
    }

    if (player.lifeState === 'alive') {
        send(ws, {
            type: 'respawn_rejected',
            reason: 'already_alive'
        });
        return;
    }

    const now = Date.now();
    const transitionTime =
        player.deathAt || player.inactiveAt || now;

    if (now - transitionTime < RESPAWN_DELAY_MS) {
        send(ws, {
            type: 'respawn_rejected',
            reason: 'cooldown'
        });
        return;
    }

    player.lifeState = 'alive';
    player.hp = getHullMaxHp(player.hull_id);
    player.burn = null;

    player.lastShotAt = 0;
    player.lastHitAt = 0;
    player.lastStateAt = 0;

    player.deathAt = null;
    player.inactiveAt = null;

    resetPlayerPosition(player);

    send(ws, {
        type: 'respawn_accepted',
        player_id: player.id,
        spawn_index: player.spawn_index
    });

    broadcastScoreboard(player.roomId);

    log(`${player.id} respawn accepted`);
}

// -----------------------------------------------------------------------------
// Message routing
// -----------------------------------------------------------------------------

function handleMessage(ws, message) {
    if (!message ||
        typeof message !== 'object' ||
        typeof message.type !== 'string') {
        sendError(ws, 'Malformed message');
        return;
    }

    switch (message.type) {

        case 'server_status': {
            const activeRooms = [...rooms.values()].filter(room => room.status === 'running' || room.status === 'waiting');
            const playersInBattle = activeRooms.reduce((sum, room) => sum + room.players.size, 0);
            const totalCapacity = activeRooms.reduce((sum, room) => sum + room.map.maxPlayers, 0);
            send(ws, {
                type: 'server_status', connected_users: [...players.values()].filter(p => p.connected).length,
                players_in_battle: playersInBattle, rooms_count: activeRooms.length,
                max_players: totalCapacity, available_slots: Math.max(0, totalCapacity - playersInBattle)
            });
            break;
        }

        case 'chat_send':
            handleChatMessage(ws, message);
            break;

        case 'pong': {
            const player = getPlayer(ws);

            if (!player ||
                !Number.isSafeInteger(message.ping_id)) {
                return;
            }

            const sentAt =
                player.pingPending.get(message.ping_id);

            if (sentAt === undefined) return;

            player.pingPending.delete(message.ping_id);

            const now = Date.now();

            if (sentAt < player.lastPingSampleAt) {
                break;
            }

            player.lastPingSampleAt = sentAt;
            player.lastPongAt = now;
            player.ping = Math.max(0, now - sentAt);

            if (player.inBattle && player.roomId) {
                broadcastScoreboard(player.roomId);
            }

            break;
        }

        case 'enter_battle':
            enterBattle(ws, message);
            break;

        case 'leave_battle':
            leaveBattle(ws, 'left_battle');
            break;

        case 'cancel_match': {
            const player = getPlayer(ws);
            const room = player && getPlayerRoom(player);
            if (room && room.status === 'waiting') {
                leaveBattle(ws, 'cancelled');
            } else {
                send(ws, { type: 'cancel_match_rejected', reason: 'match_already_running' });
            }
            break;
        }

        case 'client_ready': {
            const player = getPlayer(ws);
            const room = player && getPlayerRoom(player);
            if (!player || !room || !player.inBattle) return;
            sendBattleInitialization(ws, player, room);
            break;
        }

        case 'state':
            handleState(ws, message);
            break;

        case 'shot':
            registerShot(ws, message);
            break;

        case 'projectile_hit':
            registerHit(ws, message);
            break;

        case 'player_inactive': {
            const player = getPlayer(ws);

            if (!player || !player.inBattle) return;

            setInactive(player, 'tank_destroyed');
            break;
        }

        case 'player_killed':
            log(
                'Ignored client player_killed report from',
                ws.playerId
            );
            break;

        case 'player_respawn':
            requestRespawn(ws);
            break;

        case 'request_scoreboard': {
            const player = getPlayer(ws);

            if (!isMatchPlayer(player)) {
                send(ws, {
                    type: 'scoreboard',
                    players: []
                });
                return;
            }

            send(ws, {
                type: 'scoreboard',
                players: getMatchPlayers(null, player.roomId)
                    .sort((a, b) =>
                        b.score - a.score ||
                        b.kills - a.kills ||
                        a.deaths - b.deaths
                    )
                    .map(matchPlayer => ({
                        id: matchPlayer.id,
                        nickname: matchPlayer.nickname || matchPlayer.id,
                        score: matchPlayer.score,
                        damage_dealt: matchPlayer.damageDealt,
                        ping: matchPlayer.ping,
                        kills: matchPlayer.kills,
                        deaths: matchPlayer.deaths,
                        life_state: matchPlayer.lifeState
                    }))
            });

            break;
        }

        default:
            sendError(ws, `Unknown message type: ${message.type}`);
            break;
    }
}

// -----------------------------------------------------------------------------
// Disconnect handling
// -----------------------------------------------------------------------------

function sendWelcome(ws, player, reconnected = false) {
    const room = getPlayerRoom(player);
    send(ws, {
        type: 'welcome', player_id: player.id, identity_id: player.identityId, session_token: player.sessionToken,
        spawn_index: player.spawn_index, in_battle: player.inBattle,
        reconnected, room: room ? roomSnapshot(room) : null,
        players: room ? getMatchPlayers(player.id, room.id).map(publicPlayer) : []
    });
}

const identities = new Map();

function createPlayer(ws, identityId) {
    const playerNumber = nextPlayerId++;
    const id = `P${playerNumber}`;
    const player = {
        id, identityId, sessionToken: crypto.randomBytes(32).toString('hex'),
        ws, connected: true, disconnectedAt: null, reconnectTimer: null,
        nickname: null, inBattle: false, roomId: null,
        x: null, y: null, body_angle: 0, turret_angle: 0, state_seq: 0,
        hull_id: 'light_hull', turret_id: 'tank_turret', spawn_index: null,
        lifeState: 'inactive', hp: getHullMaxHp('light_hull'), burn: null,
        score: 0, damageDealt: 0, ping: 0, lastPingSampleAt: 0,
        lastPongAt: Date.now(), pingPending: new Map(),
        kills: 0, deaths: 0, lastStateAt: 0, lastShotAt: 0, lastHitAt: 0,
        lastChatAt: 0, deathAt: null, inactiveAt: null
    };
    players.set(id, player);
    identities.set(identityId, player);
    ws.playerId = id;
    return player;
}

function authenticateConnection(ws, message) {
    let identityId = typeof message.identity_id === 'string' ? message.identity_id : ''; 
    const token = typeof message.session_token === 'string' ? message.session_token : '';
    if (identityId === '' && token === '') {
        identityId = crypto.randomBytes(16).toString('hex');
    } else if (!/^[a-zA-Z0-9_-]{16,128}$/.test(identityId)) {
        send(ws, { type: 'authentication_rejected', reason: 'invalid_identity' });
        ws.close(1008, 'Invalid identity');
        return;
    }

    let player = identities.get(identityId);
    if (player) {
        if (player.connected) {
            send(ws, { type: 'authentication_rejected', reason: 'duplicate_session' });
            ws.close(1008, 'Session already active');
            return;
        }
        if (token !== player.sessionToken || !player.disconnectedAt ||
            Date.now() - player.disconnectedAt > RECONNECT_GRACE_MS) {
            send(ws, { type: 'authentication_rejected', reason: 'reconnect_expired' });
            ws.close(1008, 'Reconnect expired');
            return;
        }
        if (player.reconnectTimer) clearTimeout(player.reconnectTimer);
        player.reconnectTimer = null;
        player.ws = ws;
        player.connected = true;
        player.lastPongAt = Date.now();
        player.disconnectedAt = null;
        player.pingPending.clear();
        ws.playerId = player.id;
        sendWelcome(ws, player, true);
        if (player.roomId) {
            const room = getPlayerRoom(player);
            if (room && room.status === 'waiting') startRoom(room);
            broadcastScoreboard(player.roomId);
        }
        log(`Player reconnected: ${player.id}`);
        return;
    }

    player = createPlayer(ws, identityId);
    sendWelcome(ws, player, false);
    log(`Authenticated new player: ${player.id}`);
}

function expireDisconnectedPlayer(playerId, disconnectedAt) {
    const player = players.get(playerId);
    if (!player || player.connected || player.disconnectedAt !== disconnectedAt) return;

    const room = getPlayerRoom(player);
    const roomId = player.roomId;
    if (room) {
        room.players.delete(playerId);
        if (room.status === 'running') {
            broadcastToMatch({ type: 'player_left', player_id: playerId,
                nickname: player.nickname || player.id, reason: 'left' }, null, roomId);
        }
        removeShotsOwnedBy(playerId, roomId);
        clearBurnsOwnedBy(playerId, roomId);
        broadcastScoreboard(roomId);
        if (room.players.size === 0) {
            if (room.finishTimer) clearTimeout(room.finishTimer);
            if (room.endingTimer) clearTimeout(room.endingTimer);
            removeShotsInRoom(roomId);
            rooms.delete(roomId);
            log(`${roomId} removed because it became empty`);
        }
    }

    players.delete(playerId);
    identities.delete(player.identityId);
    log(`Reconnect window expired; ${playerId} permanently removed`);
}

function removePlayer(ws) {
    const player = getPlayer(ws);
    if (!player || player.ws !== ws) return;

    player.ws = null;
    player.connected = false;
    player.pingPending.clear();

    if (!player.inBattle || !player.roomId) {
        players.delete(player.id);
        identities.delete(player.identityId);
        log(`Player disconnected from menu: ${player.id}`);
        return;
    }

    const disconnectedAt = Date.now();
    player.disconnectedAt = disconnectedAt;
    player.reconnectTimer = setTimeout(
        () => expireDisconnectedPlayer(player.id, disconnectedAt),
        RECONNECT_GRACE_MS
    );
    player.reconnectTimer.unref?.();
    broadcastScoreboard(player.roomId);
    log(`Player temporarily disconnected: ${player.id}; reconnect window ${RECONNECT_GRACE_MS}ms`);
}

// -----------------------------------------------------------------------------
// WebSocket connection
// -----------------------------------------------------------------------------

wss.on('connection', (ws) => {
    ws.playerId = null;
    ws.authenticated = false;
    log('WebSocket connection opened; waiting for identity authentication');

    ws.on('message', (raw, isBinary) => {
        if (isBinary) {
            sendError(ws, 'Binary messages are not supported');
            return;
        }
        let message;
        try { message = JSON.parse(raw.toString()); }
        catch { sendError(ws, 'Invalid JSON'); return; }

        try {
            if (!ws.authenticated) {
                if (message && message.type === 'authenticate') {
                    authenticateConnection(ws, message);
                    if (ws.playerId) ws.authenticated = true;
                } else if (message && message.type === 'server_status') {
                    const activeRooms = [...rooms.values()].filter(room => room.status !== 'finished');
                    const playersInBattle = activeRooms.reduce((sum, room) => sum + room.players.size, 0);
                    const totalCapacity = activeRooms.reduce((sum, room) => sum + room.map.maxPlayers, 0);
                    send(ws, { type: 'server_status', connected_users: [...players.values()].filter(p => p.connected).length,
                        players_in_battle: playersInBattle, rooms_count: activeRooms.length,
                        max_players: totalCapacity, available_slots: Math.max(0, totalCapacity - playersInBattle) });
                } else {
                    send(ws, { type: 'authentication_required' });
                }
                return;
            }
            handleMessage(ws, message);
        } catch (error) {
            log('Message handler error:', error.stack || error.message);
            sendError(ws, 'Internal server error');
        }
    });

    ws.on('close', () => removePlayer(ws));
    ws.on('error', error => log('Socket error:', error.message));
});

// -----------------------------------------------------------------------------
// Periodic cleanup and ping
// -----------------------------------------------------------------------------

const cleanupTimer = setInterval(() => {
    pruneShots();

    const now = Date.now();

    for (const player of players.values()) {
        if (player.inBattle) {
            applyBurnTick(player, now);
        }
    }
}, 100);

const pingTimer = setInterval(() => {
    const now = Date.now();
    for (const player of players.values()) {
        if (!player.connected || !isOpen(player.ws)) continue;
        if (now - player.lastPongAt > PING_TIMEOUT_MS) {
            log(`Ping timeout for ${player.id}; closing stale connection`);
            try { player.ws.terminate(); } catch (_) {}
            continue;
        }

        const pingId = nextPingId++;

        player.pingPending.set(pingId, Date.now());

        while (player.pingPending.size > 120) {
            const oldest =
                player.pingPending.keys().next().value;

            player.pingPending.delete(oldest);
        }

        if (!send(player.ws, {
            type: 'ping',
            ping_id: pingId
        })) {
            player.pingPending.delete(pingId);
        }
    }
}, 1000);

// -----------------------------------------------------------------------------
// Startup and graceful shutdown
// -----------------------------------------------------------------------------

wss.on('listening', () => {
    log(`Listening on ${HOST}:${PORT}`);
    log(`Enabled maps: ${MAPS.size}`);
    log(`Match duration: ${MATCH_DURATION_MS / 1000}s; minimum room size: ${MIN_ROOM_PLAYERS}`);
    log(`Loaded modules: ${VALID_HULL_IDS.size} hulls, ${VALID_TURRET_IDS.size} turrets`);
});

function shutdown() {
    log('Shutting down...');

    clearInterval(cleanupTimer);
    clearInterval(pingTimer);

    for (const ws of wss.clients) {
        try {
            ws.close(1001, 'Server shutting down');
        } catch (_) {
            // Ignore shutdown errors.
        }
    }

    wss.close(() => process.exit(0));

    setTimeout(() => process.exit(0), 2000).unref();
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
