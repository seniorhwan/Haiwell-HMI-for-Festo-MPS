/**
 * Haiwell B7H-W Plus Edge Store-and-Forward Logger (Strict ES5 for Node v0.10.41 & JSHint)
 *
 * Audited against Haiwell Cloud SCADA runtime source (webserver/bin & webserver/ts):
 * 1. Node.js v0.10.41 on ARM Linux -> Strict ES5 ONLY (var, function(){}, no const/let/=>).
 * 2. Variable change events execute with 0 args -> always read values via Variable.GetByFullName().
 * 3. www.js timerEventActions() has a multi-timer `return` bug -> drive ALL periodic polling & flushing
 *    from ONE single Common.SetInterval(workerTick, 1000) loop started inside Project Start Event.
 * 4. ts/src/scripts/database.ts opens a fresh sqlite3 handle per call WITHOUT busy_timeout and mutates
 *    execTransaction(sqls) arrays in place -> serialize ALL SQLite operations through `_dbEnqueue()`
 *    FIFO queue with watchdog recovery and pass `sqls.slice()` to every execTransaction call.
 * 5. webserver/utils/goHttp.js can emit stderr warnings before stdout close -> guard Common.Ajax
 *    callback with per-request `handled` flag + flush watchdog, check `body && body.ok === true`,
 *    detect 400 rejects via Node HTTP status strings OR JSON `body.status === 400` (go-request-arm),
 *    and isolate poison-pill 400 batches 1-by-1 so 1 bad row never drops healthy neighbors.
 * 6. Track persistent per-station `seq_offset` in SQLite so accidental PLC memory resets remain
 *    strictly monotonic and never collide with UNIQUE(run_id, station_id, plc_seq).
 */

var EDGE_CFG = {
  dbPath: "/local/cycle_outbox.sdb",
  cloudUrl: "https://<CLOUD_ENDPOINT>/v1/cycles",
  apiKey: "<REDACTED_IN_PUBLIC_REPO>",
  runIdTags: ["InternalVariable_1.RUN_ID", "InternalVariable.RUN_ID", "Internal.RUN_ID", "Internal_RUN_ID", "RUN_ID"],
  defaultRunId: "festo_mps_lab",
  settleDelayMs: 650,             // Wait >= 1 full 3-PLC COM2@9600 poll round + safety margin
  outcomeRetryMs: 250,            // Extra wait if Station 2 ST2_OUTCOME is briefly 0
  pollTickMs: 1000,               // Single background timer tick (1s cycle poll + watchdog + flush)
  flushEveryTicks: 10,            // Flush every 10s -> keeps BigQuery Load Jobs well under 1500/day limit
  flushRetryDelayMs: 1000,        // Rapid drain delay when flushing backlog or isolating a 400 row
  flushTimeoutWatchdogMs: 45000,  // Force-unlock _isFlushing if go-request-arm or sync() stalls
  dbWatchdogMs: 15000,            // Force-unlock SQLite FIFO queue if sqlite3 handle stalls
  dbFlushFallbackMs: 4000,        // Bound Common.database.flush() wait on flash/SD card
  maxBatchSize: 20,
  keepSentRows: 200
};

// Map Haiwell FullName tags ("DeviceName.TagName" as verified in bin/nodeVar.js)
// Ensure "Always collect" is checked on ALL PLC variables in Haiwell Cloud SCADA Variable Manager.
var TAGS = {
  "1": {
    seq: "Modbus_1.ST1_SEQ",            // FX3U D212 (latched, incremented LAST)
    totalTick: "Modbus_1.ST1_TOTAL",    // FX3U D200 (10ms ticks)
    batchCount: "Modbus_1.ST1_BATCH",   // FX3U D210 (optional)
    lifeCount: "Modbus_1.ST1_LIFE",     // FX3U D211 (optional latched lifetime)
    steps: [
      { key: "m30_pusher_ext_ms",   tag: "Modbus_1.ST1_S1" }, // D201
      { key: "m31_pusher_ret_ms",   tag: "Modbus_1.ST1_S2" }, // D202
      { key: "m32_changer_mag_ms",  tag: "Modbus_1.ST1_S3" }, // D203
      { key: "m33_vacuum_on_ms",    tag: "Modbus_1.ST1_S4" }, // D204
      { key: "m34_changer_test_ms", tag: "Modbus_1.ST1_S5" }, // D205
      { key: "m35_vacuum_off_ms",   tag: "Modbus_1.ST1_S6" }, // D206
      { key: "m36_changer_ret_ms",  tag: "Modbus_1.ST1_S7" }, // D207
      { key: "m37_mag_off_ms",      tag: "Modbus_1.ST1_S8" }, // D208
      { key: "m38_handoff_ms",      tag: "Modbus_1.ST1_S9" }  /* D209 */
    ]
  },
  "2": {
    seq: "Modbus_2.ST2_SEQ",            // FX3U D229 (latched, incremented LAST)
    totalTick: "Modbus_2.ST2_TOTAL",    // FX3U D220 (10ms ticks)
    outcomeTag: "Modbus_2.ST2_OUTCOME", // FX3U D221 (1=ACCEPT, 2=REJECT)
    batchCount: "Modbus_2.ST2_BATCH",   // FX3U D227 (optional)
    lifeCount: "Modbus_2.ST2_LIFE",     // FX3U D228 (optional latched lifetime)
    steps: [
      { key: "m30_detect_ms",         tag: "Modbus_2.ST2_S1" }, // D222
      { key: "m31_or_m40_lift_ms",    tag: "Modbus_2.ST2_S2" }, // D223
      { key: "m32_or_m42_push_ms",    tag: "Modbus_2.ST2_S3" }, // D224
      { key: "m33_or_m43_retract_ms", tag: "Modbus_2.ST2_S4" }, // D225
      { key: "m34_lift_down_ms",      tag: "Modbus_2.ST2_S5" }, // D226
      { key: "m36_prelift_wait_ms",   tag: "Modbus_2.ST2_PREWAIT" } /* D230 (4X230) */
    ]
  },
  "3": {
    seq: "Modbus_3D.ST3_SEQ",           // Delta ES2 D439 (latched, incremented LAST)
    totalTick: "Modbus_3D.ST3_TOTAL",   // Delta ES2 D430 (10ms ticks)
    batchCount: "Modbus_3D.COUNTER",    // Delta ES2 D100 (existing counter)
    lifeCount: "Modbus_3D.ST3_LIFE",    // Delta ES2 D410 (latched lifetime C112 copy)
    steps: [
      { key: "m100_table_index_ms", tag: "Modbus_3D.ST3_S1" }, // D431
      { key: "m12x_orient_chk_ms",  tag: "Modbus_3D.ST3_S2" }, // D432
      { key: "m130_clamp_ms",       tag: "Modbus_3D.ST3_S3" }, // D433
      { key: "m131_spinup_ms",      tag: "Modbus_3D.ST3_S4" }, // D434
      { key: "m132_drill_down_ms",  tag: "Modbus_3D.ST3_S5" }, // D435
      { key: "m133_drill_up_ms",    tag: "Modbus_3D.ST3_S6" }, // D436
      { key: "m134_unclamp_ms",     tag: "Modbus_3D.ST3_S7" }, // D437
      { key: "m14x_eject_ms",       tag: "Modbus_3D.ST3_S8" }, // D438
      { key: "piece_residence_ms",  tag: "Modbus_3D.ST3_RESIDENCE" }, // D440 (4X4536)
      { key: "piece_orient_ms",     tag: "Modbus_3D.ST3_P_ORIENT" },  // D441 (4X4537)
      { key: "piece_drill_ms",      tag: "Modbus_3D.ST3_P_DRILL" }    /* D442 (4X4538) */
    ]
  }
};

var _dbReady = false;
var _initInProgress = false;
var _isFlushing = false;
var _flushStartedMs = 0;
var _flushGen = 0;
var _singleFlushRemaining = 0;
var _workerStarted = false;
var _tickCount = 0;

// In-memory state keyed by string stationId ("1", "2", "3")
var _lastQueuedKey = { "1": "", "2": "", "3": "" };
var _lastSeenRunId = { "1": "", "2": "", "3": "" };
var _lastSeenRawSeq = { "1": 0, "2": 0, "3": 0 };
var _seqOffset = { "1": 0, "2": 0, "3": 0 };
var _pendingCaptureKey = { "1": "", "2": "", "3": "" };

// Strict FIFO SQLite operation queue with watchdog recovery to eliminate deadlocks
var _dbQueue = [];
var _dbBusy = false;
var _dbStartedMs = 0;
var _dbOpGen = 0;

function logErr(fmt, arg) {
  if (typeof Common !== "undefined" && Common.logger && Common.logger.error) {
    Common.logger.error(fmt, arg);
    return;
  }
  var msg = String(fmt || "").replace("%s", arg === undefined ? "" : String(arg));
  if (typeof Common !== "undefined" && typeof Common.Log === "function") {
    Common.Log("[MPSLogger] " + msg);
  }
}

function _drainDbQueue() {
  if (_dbBusy || _dbQueue.length === 0) {
    return;
  }
  _dbBusy = true;
  _dbStartedMs = new Date().getTime();
  var opGen = ++_dbOpGen;
  var taskFn = _dbQueue.shift();
  var advanced = false;

  function done() {
    if (advanced || opGen !== _dbOpGen) {
      return;
    }
    advanced = true;
    _dbBusy = false;
    _dbStartedMs = 0;
    _drainDbQueue();
  }

  try {
    taskFn(done);
  } catch (syncErr) {
    logErr("dbQueue sync err: %s", String(syncErr));
    done();
  }
}

function _dbEnqueue(taskFn) {
  _dbQueue.push(taskFn);
  _drainDbQueue();
}

function dbQuerySafe(sql, cb) {
  _dbEnqueue(function (done) {
    var settled = false;
    function finish(err, rows) {
      if (settled) { return; }
      settled = true;
      done();
      if (cb) { cb(err, rows); }
    }
    Common.database.query(EDGE_CFG.dbPath, sql, finish);
  });
}

function dbExecSafe(sql, cb) {
  _dbEnqueue(function (done) {
    var settled = false;
    function finish(err) {
      if (settled) { return; }
      settled = true;
      done();
      if (cb) { cb(err); }
    }
    Common.database.exec(EDGE_CFG.dbPath, sql, finish);
  });
}

function dbExecTxSafe(sqls, cb) {
  // Always clone array because database.ts execTransaction mutates sqls via unshift/push
  var copySqls = sqls.slice();
  _dbEnqueue(function (done) {
    var settled = false;
    function finish(err) {
      if (settled) { return; }
      settled = true;
      done();
      if (cb) { cb(err); }
    }
    Common.database.execTransaction(EDGE_CFG.dbPath, copySqls, finish);
  });
}

function dbFlushSafe(cb) {
  _dbEnqueue(function (done) {
    var settled = false;
    function finish(err) {
      if (settled) { return; }
      settled = true;
      done();
      if (cb) { cb(err); }
    }
    if (Common.database.flush) {
      Common.SetTimeout(function () {
        finish(null);
      }, EDGE_CFG.dbFlushFallbackMs);
      Common.database.flush(finish);
    } else {
      finish(null);
    }
  });
}

function sqlEsc(val) {
  return String(val).replace(/'/g, "''");
}

function trimStr(val) {
  return String(val).replace(/^\s+|\s+$/g, "");
}

function padNum(n, width) {
  var s = String(n);
  while (s.length < width) {
    s = "0" + s;
  }
  return s;
}

function toUtcIso(dt) {
  if (dt && typeof dt.toISOString === "function") {
    return dt.toISOString();
  }
  var d = dt || new Date();
  return (
    d.getUTCFullYear() + "-" +
    padNum(d.getUTCMonth() + 1, 2) + "-" +
    padNum(d.getUTCDate(), 2) + "T" +
    padNum(d.getUTCHours(), 2) + ":" +
    padNum(d.getUTCMinutes(), 2) + ":" +
    padNum(d.getUTCSeconds(), 2) + "." +
    padNum(d.getUTCMilliseconds(), 3) + "Z"
  );
}

function readNum(fullName, fallback) {
  if (!fullName) {
    return fallback;
  }
  var v = Variable.GetByFullName(fullName);
  if (v === null || v === undefined || v === "") {
    return fallback;
  }
  var n = Number(v);
  if (isNaN(n)) {
    return fallback;
  }
  return Math.round(n);
}

function getActiveRunId() {
  for (var i = 0; i < EDGE_CFG.runIdTags.length; i++) {
    var val = Variable.GetByFullName(EDGE_CFG.runIdTags[i]);
    if (val !== null && val !== undefined) {
      var trimmed = trimStr(val);
      if (trimmed !== "") {
        return trimmed;
      }
    }
  }
  return EDGE_CFG.defaultRunId;
}

function computeNextSeqState(sid, runId, rawSeq) {
  var prevRunId = _lastSeenRunId[sid] || "";
  var prevRaw = _lastSeenRawSeq[sid] || 0;
  var offset = _seqOffset[sid] || 0;

  if (prevRunId !== "" && runId !== prevRunId) {
    offset = 0;
    prevRaw = 0;
  } else if (prevRaw > 0 && rawSeq < prevRaw) {
    // PLC memory reset or wrap detected within same run_id: advance offset cleanly
    offset = offset + prevRaw;
  }

  return {
    effectiveSeq: offset + rawSeq,
    seqOffset: offset,
    rawSeq: rawSeq
  };
}

function parseRunIdFromStateKey(stateKey) {
  var s = String(stateKey || "");
  var idx = s.lastIndexOf(":");
  if (idx > 0) {
    return s.substring(0, idx);
  }
  return "";
}

function checkWatchdogs() {
  var nowMs = new Date().getTime();
  if (_dbBusy && _dbStartedMs > 0 && (nowMs - _dbStartedMs) > EDGE_CFG.dbWatchdogMs) {
    logErr("dbQueue watchdog reset after %sms", String(nowMs - _dbStartedMs));
    _dbOpGen += 1;
    _dbBusy = false;
    _dbStartedMs = 0;
    _drainDbQueue();
  }
  if (_isFlushing && _flushStartedMs > 0 && (nowMs - _flushStartedMs) > EDGE_CFG.flushTimeoutWatchdogMs) {
    logErr("flushOutbox watchdog reset after %sms", String(nowMs - _flushStartedMs));
    _flushGen += 1;
    _isFlushing = false;
    _flushStartedMs = 0;
  }
}

// --- Hybrid Alarm Engine (12 Real ST1/ST2/ST3 Alarms), Global Line Control & Logger UI Sync (Strict ES5) ---
var _almState = {
  st1Off: false,
  st2Off: false,
  st3Off: false,
  magCnt: 0,
  magEmpty: false,
  vacCnt: 0,
  vacFault: false,
  st1JamCnt: 0,
  st1Timeout: false,
  st2ColCnt: 0,
  st2Collision: false,
  st2LiftCnt: 0,
  st2LiftFault: false,
  st2HandCnt: 0,
  st2HandoffJam: false,
  st3TblCnt: 0,
  st3TableJam: false,
  st3DrilCnt: 0,
  st3DrillFault: false,
  st3EjCnt: 0,
  st3EjectJam: false
};
var _almHist = ["---", "---", "---"];
var _telemetryTick = 0;

function pad2(n) {
  return n < 10 ? "0" + n : String(n);
}

function nowTimeStr() {
  var d = new Date();
  return pad2(d.getHours()) + ":" + pad2(d.getMinutes()) + ":" + pad2(d.getSeconds());
}

function setSysTag(name, val) {
  try {
    Variable.SetByFullName("HMI_SYS." + name, val);
  } catch (e) {}
}

function getSysTag(name) {
  try {
    return Variable.GetByFullName("HMI_SYS." + name);
  } catch (e) {
    return 0;
  }
}

function getVarNum(fullName) {
  try {
    var v = Variable.GetByFullName(fullName);
    var n = Number(v);
    return isNaN(n) ? 0 : n;
  } catch (e) {
    return 0;
  }
}

function pulseAllPlcs(t1, t2, t3) {
  try {
    Variable.SetByFullName(t1, 1);
    Variable.SetByFullName(t2, 1);
    Variable.SetByFullName(t3, 1);
    Common.SetTimeout(function () {
      try {
        Variable.SetByFullName(t1, 0);
        Variable.SetByFullName(t2, 0);
        Variable.SetByFullName(t3, 0);
      } catch (e2) {}
    }, 300);
  } catch (e) {}
}

function processGlobalLineCommands() {
  if (Number(getSysTag("CMD_START_ALL")) === 1) {
    setSysTag("CMD_START_ALL", 0);
    pulseAllPlcs("Modbus_1.START", "Modbus_2.M_50_START", "Modbus_3D.M40_START");
  }
  if (Number(getSysTag("CMD_STOP_ALL")) === 1) {
    setSysTag("CMD_STOP_ALL", 0);
    pulseAllPlcs("Modbus_1.STOP", "Modbus_2.M_51_STOP", "Modbus_3D.M41_STOP");
  }
  if (Number(getSysTag("CMD_RESET_ALL")) === 1) {
    setSysTag("CMD_RESET_ALL", 0);
    pulseAllPlcs("Modbus_1.RESET", "Modbus_2.M_52_RESET", "Modbus_3D.M42_RESET");
  }
}

function recordAlarmTransition(code, state, message) {
  var ts = nowTimeStr();
  var line = ts + " | " + state + " | " + message;
  _almHist.unshift(line);
  if (_almHist.length > 3) {
    _almHist.length = 3;
  }
  setSysTag("ALM_HIST_1", _almHist[0]);
  setSysTag("ALM_HIST_2", _almHist[1]);
  setSysTag("ALM_HIST_3", _almHist[2]);
  dbExecSafe(
    "INSERT INTO alarm_events (ts, code, state, message) VALUES ('" +
      sqlEsc(ts) + "', '" + sqlEsc(code) + "', '" + sqlEsc(state) + "', '" + sqlEsc(message) + "');",
    function () {}
  );
}

function checkAlarmBit(prev, cur, code, msg, sysTag) {
  setSysTag(sysTag, cur ? 1 : 0);
  if (cur && !prev) {
    recordAlarmTransition(code, "RAISED", msg);
  } else if (!cur && prev) {
    recordAlarmTransition(code, "CLEARED", msg);
  }
  return cur;
}

// FX3U clone PLCs (Modbus_1 ST1 & Modbus_2 ST2) have INVERTED (active-low) X inputs:
// raw === 0 means sensor is PHYSICALLY TRIGGERED/ACTIVE; raw === 1 means INACTIVE.
// Outputs (Y) on ST1/ST2 and all I/O on ST3 Delta (Modbus_3D) are normal active-high (1 = active).
function fxActive(fullName) {
  return getVarNum(fullName) === 0;
}

function evaluateAlarmRules() {
  // 1-3. PLC Communication Offline Alarms
  var st1Off = getVarNum("Modbus_1._commStatus") === 0;
  var st2Off = getVarNum("Modbus_2._commStatus") === 0;
  var st3Off = getVarNum("Modbus_3D._commStatus") === 0;

  // 4. ST1 Magazine Empty (FX3U inverted: X0 active === 0 sustained >= 3s)
  if (!st1Off && fxActive("Modbus_1.X0")) {
    _almState.magCnt += 1;
  } else {
    _almState.magCnt = 0;
  }
  var magEmpty = _almState.magCnt >= 3;

  // 5. ST1 Vacuum Fault (Y1 vacuum ON without X3 pressure active [X3===0] >= 3s)
  if (!st1Off && getVarNum("Modbus_1.Y1") === 1 && !fxActive("Modbus_1.X3")) {
    _almState.vacCnt += 1;
  } else {
    _almState.vacCnt = 0;
  }
  var vacFault = _almState.vacCnt >= 3;

  // 6. ST1 Pusher / Swivel Arm Stuck (FX3U inverted: neither X1/X2 active or neither X4/X5 active >= 4s, or ST1 cycle > 15s)
  var st1PushMid = !fxActive("Modbus_1.X1") && !fxActive("Modbus_1.X2");
  var st1ArmMid = !fxActive("Modbus_1.X4") && !fxActive("Modbus_1.X5");
  if (!st1Off && (st1PushMid || st1ArmMid)) {
    _almState.st1JamCnt += 1;
  } else {
    _almState.st1JamCnt = 0;
  }
  var st1Timeout = _almState.st1JamCnt >= 4 || getVarNum("Modbus_1.ST1_TOTAL") > 1500;

  // 7. ST2 Swivel Arm / Lifting Module Collision Conflict (FX3U inverted X inputs)
  // Per festo_station1_io.csv: ST1 X4 = Changer at Testing (active=0), ST1 Y3 = Arm to Testing (active=1)
  // Per festo_station2_io.csv: ST2 X4 = Lift Upper (active=0), ST2 Y1 = Lift Up (active=1), ST2 Y7 = Testing Ready (active=1)
  var st1AtTest = !st1Off && (fxActive("Modbus_1.X4") || getVarNum("Modbus_1.Y3") === 1);
  var st2LiftUp = !st2Off && (fxActive("Modbus_2.X4") || getVarNum("Modbus_2.Y1") === 1);
  var st2ReadyWhileUp = !st2Off && fxActive("Modbus_2.X4") && getVarNum("Modbus_2.Y7") === 1;
  if ((st1AtTest && st2LiftUp) || st2ReadyWhileUp) {
    _almState.st2ColCnt += 1;
  } else {
    _almState.st2ColCnt = 0;
  }
  var st2Collision = _almState.st2ColCnt >= 1;

  // 8. ST2 Lift / Pusher Jam (FX3U inverted: lift mid-travel !X4 & !X5 >= 4s, coil conflict Y0&Y1, or pusher Y2 stuck !X6 >= 4s)
  var st2LiftMid = !fxActive("Modbus_2.X4") && !fxActive("Modbus_2.X5");
  var st2LiftConflict = getVarNum("Modbus_2.Y0") === 1 && getVarNum("Modbus_2.Y1") === 1;
  var st2PusherStuck = getVarNum("Modbus_2.Y2") === 1 && !fxActive("Modbus_2.X6");
  if (!st2Off && (st2LiftMid || st2LiftConflict || st2PusherStuck)) {
    _almState.st2LiftCnt += 1;
  } else {
    _almState.st2LiftCnt = 0;
  }
  var st2LiftFault = _almState.st2LiftCnt >= 4;

  // 9. ST2 Handoff / Chute Jam (FX3U inverted: item at X0 active & lift down X5 active >= 12s, pre-wait > 10s, or cycle > 15s)
  if (!st2Off && fxActive("Modbus_2.X0") && fxActive("Modbus_2.X5")) {
    _almState.st2HandCnt += 1;
  } else {
    _almState.st2HandCnt = 0;
  }
  var st2HandoffJam =
    _almState.st2HandCnt >= 12 ||
    getVarNum("Modbus_2.ST2_PREWAIT") > 1000 ||
    getVarNum("Modbus_2.ST2_TOTAL") > 1500;

  // 10. ST3 Turntable Stuck (Y1 rotating without X5 lock >= 4s, unlocked >= 5s, or table index ST3_S1 > 3.0s)
  if (!st3Off && (getVarNum("Modbus_3D.Y_1") === 1 || getVarNum("Modbus_3D.X_5") === 0)) {
    _almState.st3TblCnt += 1;
  } else {
    _almState.st3TblCnt = 0;
  }
  var st3TableJam = _almState.st3TblCnt >= 4 || getVarNum("Modbus_3D.ST3_S1") > 300;

  // 11. ST3 Drill Fault / Turntable Interlock (Y1 rotating while drill not at X3 top, Y2&Y3 conflict, or drill mid-travel >= 4s)
  var st3DrillCrash = !st3Off && getVarNum("Modbus_3D.Y_1") === 1 && getVarNum("Modbus_3D.X_3") === 0;
  var st3DrillConflict = !st3Off && getVarNum("Modbus_3D.Y_2") === 1 && getVarNum("Modbus_3D.Y_3") === 1;
  var st3DrillMid = !st3Off && getVarNum("Modbus_3D.X_3") === 0 && getVarNum("Modbus_3D.X_4") === 0;
  if (st3DrillMid) {
    _almState.st3DrilCnt += 1;
  } else {
    _almState.st3DrilCnt = 0;
  }
  var st3DrillFault = st3DrillCrash || st3DrillConflict || _almState.st3DrilCnt >= 4;

  // 12. ST3 Ejector / Cycle Jam (Y6 ejector stuck ON >= 3s, eject step ST3_S8 > 2.5s, or ST3 cycle > 25s)
  if (!st3Off && getVarNum("Modbus_3D.Y_6") === 1) {
    _almState.st3EjCnt += 1;
  } else {
    _almState.st3EjCnt = 0;
  }
  var st3EjectJam =
    _almState.st3EjCnt >= 3 ||
    getVarNum("Modbus_3D.ST3_S8") > 250 ||
    getVarNum("Modbus_3D.ST3_TOTAL") > 2500;

  _almState.st1Off = checkAlarmBit(_almState.st1Off, st1Off, "ST1_OFF", "PLC 1 (Distribution) Offline", "ALM_ST1_OFFLINE");
  _almState.st2Off = checkAlarmBit(_almState.st2Off, st2Off, "ST2_OFF", "PLC 2 (Testing) Offline", "ALM_ST2_OFFLINE");
  _almState.st3Off = checkAlarmBit(_almState.st3Off, st3Off, "ST3_OFF", "PLC 3 (Processing) Offline", "ALM_ST3_OFFLINE");
  _almState.magEmpty = checkAlarmBit(_almState.magEmpty, magEmpty, "ST1_MAG", "ST1 Magazine Empty (X0)", "ALM_MAG_EMPTY");
  _almState.vacFault = checkAlarmBit(_almState.vacFault, vacFault, "ST1_VAC", "ST1 Vacuum Fault (Y1/X3)", "ALM_VAC_FAULT");
  _almState.st1Timeout = checkAlarmBit(_almState.st1Timeout, st1Timeout, "ST1_JAM", "ST1 Pusher / Swivel Arm Stuck", "ALM_ST1_TIMEOUT");
  _almState.st2Collision = checkAlarmBit(_almState.st2Collision, st2Collision, "ST2_COL", "ST2 Arm / Lift Collision Conflict", "ALM_ST2_COLLISION");
  _almState.st2LiftFault = checkAlarmBit(_almState.st2LiftFault, st2LiftFault, "ST2_LIFT", "ST2 Lift / Pusher Jam", "ALM_ST2_LIFT_FAULT");
  _almState.st2HandoffJam = checkAlarmBit(_almState.st2HandoffJam, st2HandoffJam, "ST2_HAND", "ST2 Handoff / Chute Jam", "ALM_ST2_HANDOFF_JAM");
  _almState.st3TableJam = checkAlarmBit(_almState.st3TableJam, st3TableJam, "ST3_TBL", "ST3 Turntable Stuck (Y1/X5)", "ALM_ST3_TABLE_JAM");
  _almState.st3DrillFault = checkAlarmBit(_almState.st3DrillFault, st3DrillFault, "ST3_DRIL", "ST3 Drill / Table Interlock Fault", "ALM_ST3_DRILL_FAULT");
  _almState.st3EjectJam = checkAlarmBit(_almState.st3EjectJam, st3EjectJam, "ST3_EJCT", "ST3 Ejector / Cycle Overtime Jam", "ALM_ST3_EJECT_JAM");

  var activeCount = 0;
  var lastMsg = "ALL SYSTEMS NORMAL";
  if (_almState.st1Off) { activeCount += 1; lastMsg = "PLC 1 (Distribution) Offline"; }
  if (_almState.st2Off) { activeCount += 1; lastMsg = "PLC 2 (Testing) Offline"; }
  if (_almState.st3Off) { activeCount += 1; lastMsg = "PLC 3 (Processing) Offline"; }
  if (_almState.magEmpty) { activeCount += 1; lastMsg = "ST1 Magazine Empty (X0)"; }
  if (_almState.vacFault) { activeCount += 1; lastMsg = "ST1 Vacuum Fault (Y1/X3)"; }
  if (_almState.st1Timeout) { activeCount += 1; lastMsg = "ST1 Pusher / Swivel Arm Stuck"; }
  if (_almState.st2Collision) { activeCount += 1; lastMsg = "ST2 Arm / Lift Collision Conflict"; }
  if (_almState.st2LiftFault) { activeCount += 1; lastMsg = "ST2 Lift / Pusher Jam"; }
  if (_almState.st2HandoffJam) { activeCount += 1; lastMsg = "ST2 Handoff / Chute Jam"; }
  if (_almState.st3TableJam) { activeCount += 1; lastMsg = "ST3 Turntable Stuck (Y1/X5)"; }
  if (_almState.st3DrillFault) { activeCount += 1; lastMsg = "ST3 Drill / Table Interlock Fault"; }
  if (_almState.st3EjectJam) { activeCount += 1; lastMsg = "ST3 Ejector / Cycle Overtime Jam"; }

  if (Number(getSysTag("ALM_ACK_CMD")) === 1) {
    setSysTag("ALM_ACK_CMD", 0);
    recordAlarmTransition("ACK_ALL", "ACK", "Operator acknowledged alarms");
  }

  setSysTag("ALM_ACTIVE_COUNT", activeCount);
  setSysTag("ALM_ANY_ACTIVE", activeCount > 0 ? 1 : 0);
  setSysTag("ALM_LAST_MSG", lastMsg);
}

function syncLoggerTelemetryToHmi() {
  if (Number(getSysTag("LOG_FLUSH_CMD")) === 1) {
    setSysTag("LOG_FLUSH_CMD", 0);
    setSysTag("LOG_STATUS_MSG", "Manual flush triggered...");
    flushOutbox();
  }
  _telemetryTick += 1;
  if (_telemetryTick < 5) {
    return;
  }
  _telemetryTick = 0;
  dbQuerySafe(
    "SELECT status, COUNT(*) AS cnt, MAX(last_error) AS err FROM cycle_outbox GROUP BY status;",
    function (qErr, rows) {
      if (qErr || !rows) {
        return;
      }
      var pending = 0;
      var sent = 0;
      var dead = 0;
      var lastErr = "None";
      for (var i = 0; i < rows.length; i++) {
        var st = String(rows[i].status || "");
        var cnt = Number(rows[i].cnt || 0);
        if (st === "PENDING") { pending = cnt; }
        else if (st === "SENT") { sent = cnt; }
        else if (st === "DEAD") { dead = cnt; }
        if (rows[i].err) { lastErr = String(rows[i].err); }
      }
      setSysTag("LOG_PENDING_CNT", pending);
      setSysTag("LOG_SENT_CNT", sent);
      setSysTag("LOG_DEAD_CNT", dead);
      setSysTag("LOG_CLOUD_OK", dead === 0 ? 1 : 0);
      setSysTag("LOG_STATUS_MSG", "Queue: " + pending + " pending / " + sent + " sent");
      setSysTag("LOG_LAST_ERROR", lastErr.substring(0, 80));
    }
  );
}

function workerTick() {
  if (!_dbReady) {
    return;
  }
  checkWatchdogs();
  _tickCount += 1;

  // Periodic safety poll catches any cycle that finished during boot or missed an edge
  captureStationCycle(1, true);
  captureStationCycle(2, true);
  captureStationCycle(3, true);

  processGlobalLineCommands();
  evaluateAlarmRules();
  syncLoggerTelemetryToHmi();

  if (_tickCount >= EDGE_CFG.flushEveryTicks) {
    _tickCount = 0;
    flushOutbox();
  }
}

function ensureStateMigrations(cb) {
  dbQuerySafe("PRAGMA table_info(station_state_v2);", function (pErr, cols) {
    if (pErr || !cols) {
      cb();
      return;
    }
    var hasRaw = false;
    var hasOffset = false;
    for (var i = 0; i < cols.length; i++) {
      if (cols[i].name === "last_raw_seq") { hasRaw = true; }
      if (cols[i].name === "seq_offset") { hasOffset = true; }
    }
    var alters = [];
    if (!hasRaw) {
      alters.push("ALTER TABLE station_state_v2 ADD COLUMN last_raw_seq INTEGER NOT NULL DEFAULT 0;");
    }
    if (!hasOffset) {
      alters.push("ALTER TABLE station_state_v2 ADD COLUMN seq_offset INTEGER NOT NULL DEFAULT 0;");
    }
    if (alters.length === 0) {
      cb();
      return;
    }
    dbExecTxSafe(alters, function () {
      cb();
    });
  });
}

function initCloudLogger() {
  if (_dbReady || _initInProgress) {
    return;
  }
  _initInProgress = true;

  _dbEnqueue(function (done) {
    Common.database.createDatabase(EDGE_CFG.dbPath, function (createErr) {
      var msg = createErr ? String(createErr.message || createErr) : "";
      if (createErr && msg.indexOf("database exists") === -1) {
        _initInProgress = false;
        logErr("createDatabase failed: %s", msg);
        done();
        return;
      }
      done();

      var ddl = [
        "CREATE TABLE IF NOT EXISTS cycle_outbox (" +
          "id INTEGER PRIMARY KEY AUTOINCREMENT," +
          "run_id TEXT NOT NULL," +
          "station_id INTEGER NOT NULL," +
          "plc_seq INTEGER NOT NULL," +
          "payload_json TEXT NOT NULL," +
          "status TEXT NOT NULL DEFAULT 'PENDING'," +
          "attempts INTEGER NOT NULL DEFAULT 0," +
          "last_error TEXT," +
          "created_at TEXT NOT NULL," +
          "UNIQUE(run_id, station_id, plc_seq)" +
        ");",
        "CREATE TABLE IF NOT EXISTS station_state_v2 (" +
          "station_id INTEGER PRIMARY KEY," +
          "last_key TEXT NOT NULL," +
          "last_seq INTEGER NOT NULL DEFAULT 0," +
          "last_raw_seq INTEGER NOT NULL DEFAULT 0," +
          "seq_offset INTEGER NOT NULL DEFAULT 0" +
        ");",
        "CREATE TABLE IF NOT EXISTS alarm_events (" +
          "id INTEGER PRIMARY KEY AUTOINCREMENT," +
          "ts TEXT NOT NULL," +
          "code TEXT NOT NULL," +
          "state TEXT NOT NULL," +
          "message TEXT NOT NULL" +
        ");"
      ];

      dbExecTxSafe(ddl, function (sqlErr) {
        if (sqlErr) {
          _initInProgress = false;
          logErr("init tables failed: %s", String(sqlErr));
          return;
        }
        ensureStateMigrations(function () {
          var qState = "SELECT station_id, last_key, last_seq, last_raw_seq, seq_offset FROM station_state_v2;";
          dbQuerySafe(qState, function (qErr, rows) {
            if (!qErr && rows) {
              for (var i = 0; i < rows.length; i++) {
                var kId = String(rows[i].station_id);
                var savedKey = String(rows[i].last_key || "");
                var savedSeq = Number(rows[i].last_seq || 0);
                var savedRaw = Number(rows[i].last_raw_seq || 0);
                var savedOffset = Number(rows[i].seq_offset || 0);

                _lastQueuedKey[kId] = savedKey;
                _lastSeenRunId[kId] = parseRunIdFromStateKey(savedKey);
                _lastSeenRawSeq[kId] = (savedRaw > 0 || savedOffset > 0) ? savedRaw : savedSeq;
                _seqOffset[kId] = savedOffset;
              }
            }
            _initInProgress = false;
            _dbReady = true;
            if (!_workerStarted) {
              _workerStarted = true;
              Common.SetInterval(workerTick, EDGE_CFG.pollTickMs);
            }
            // Immediately sweep any uncaptured values + pending outbox rows after startup
            workerTick();
            flushOutbox();
          });
        });
      });
    });
  });
}

function readAndEnqueueCycle(sid, stNum, cfg, expectedKey, outcomeRetryDone) {
  var rawSeq = readNum(cfg.seq, 0);
  if (rawSeq <= 0) {
    _pendingCaptureKey[sid] = "";
    return;
  }

  var runId = getActiveRunId();
  var seqState = computeNextSeqState(sid, runId, rawSeq);
  var seq = seqState.effectiveSeq;
  var stateKey = runId + ":" + seq;

  if (stateKey === _lastQueuedKey[sid]) {
    _lastSeenRunId[sid] = runId;
    _lastSeenRawSeq[sid] = rawSeq;
    _seqOffset[sid] = seqState.seqOffset;
    _pendingCaptureKey[sid] = "";
    return;
  }

  var outcome = "DONE";
  if (stNum === 2) {
    var rawOut = readNum(cfg.outcomeTag, 0);
    if (rawOut === 1) {
      outcome = "ACCEPT";
    } else if (rawOut === 2) {
      outcome = "REJECT";
    } else if (!outcomeRetryDone) {
      Common.SetTimeout(function () {
        readAndEnqueueCycle(sid, stNum, cfg, expectedKey, true);
      }, EDGE_CFG.outcomeRetryMs);
      return;
    } else {
      _pendingCaptureKey[sid] = "";
      logErr("Station 2 seq skipped due to invalid ST2_OUTCOME=%s", rawOut);
      return;
    }
  } else if (stNum === 3) {
    outcome = "INDEX_DONE";
  }

  var totalMs = readNum(cfg.totalTick, 0) * 10;
  var stepsObj = {};
  for (var i = 0; i < cfg.steps.length; i++) {
    stepsObj[cfg.steps[i].key] = readNum(cfg.steps[i].tag, 0) * 10;
  }

  var nowIso = toUtcIso(new Date());
  var ev = {
    run_id: runId,
    station_id: stNum,
    plc_seq: seq,
    outcome: outcome,
    total_ms: totalMs,
    steps: stepsObj,
    batch_count: readNum(cfg.batchCount, null),
    life_count: readNum(cfg.lifeCount, null),
    hmi_ts: nowIso
  };

  var payloadStr = JSON.stringify(ev);
  var sqls = [
    "INSERT OR IGNORE INTO cycle_outbox (run_id, station_id, plc_seq, payload_json, created_at) VALUES ('" +
      sqlEsc(runId) + "'," + stNum + "," + seq + ",'" + sqlEsc(payloadStr) + "','" + sqlEsc(nowIso) + "');",
    "INSERT OR REPLACE INTO station_state_v2 (station_id, last_key, last_seq, last_raw_seq, seq_offset) VALUES (" +
      stNum + ",'" + sqlEsc(stateKey) + "'," + seq + "," + rawSeq + "," + seqState.seqOffset + ");"
  ];

  // Optimistically remember in memory inside JS event loop; reset if DB write fails
  var prevRunId = _lastSeenRunId[sid];
  var prevRawSeq = _lastSeenRawSeq[sid];
  var prevOffset = _seqOffset[sid];
  var prevQueuedKey = _lastQueuedKey[sid];

  _lastSeenRunId[sid] = runId;
  _lastSeenRawSeq[sid] = rawSeq;
  _seqOffset[sid] = seqState.seqOffset;
  _lastQueuedKey[sid] = stateKey;
  _pendingCaptureKey[sid] = "";

  dbExecTxSafe(sqls, function (err) {
    if (err) {
      if (_lastQueuedKey[sid] === stateKey) {
        _lastQueuedKey[sid] = prevQueuedKey;
        _lastSeenRunId[sid] = prevRunId;
        _lastSeenRawSeq[sid] = prevRawSeq;
        _seqOffset[sid] = prevOffset;
      }
      logErr("capture enqueue err: %s", String(err));
    }
  });
}

function captureStationCycle(stationId, fromPoll) {
  if (!_dbReady) {
    return;
  }
  var stNum = Number(stationId);
  var sid = String(stNum);
  var cfg = TAGS[sid];
  if (!cfg) {
    return;
  }

  var rawNow = readNum(cfg.seq, 0);
  if (rawNow <= 0) {
    return;
  }
  if (fromPoll && rawNow === _lastSeenRawSeq[sid]) {
    return;
  }

  var runIdNow = getActiveRunId();
  var proj = computeNextSeqState(sid, runIdNow, rawNow);
  var keyNow = runIdNow + ":" + proj.effectiveSeq;

  if (keyNow === _lastQueuedKey[sid] || keyNow === _pendingCaptureKey[sid]) {
    _lastSeenRunId[sid] = runIdNow;
    _lastSeenRawSeq[sid] = rawNow;
    _seqOffset[sid] = proj.seqOffset;
    return;
  }
  _pendingCaptureKey[sid] = keyNow;

  // Delay slightly after Seq change so contiguous Modbus register reads finish arriving
  Common.SetTimeout(function () {
    readAndEnqueueCycle(sid, stNum, cfg, keyNow, false);
  }, EDGE_CFG.settleDelayMs);
}

function flushOutbox() {
  if (!_dbReady || _isFlushing) {
    return;
  }
  _isFlushing = true;
  _flushStartedMs = new Date().getTime();
  var myFlushGen = ++_flushGen;

  function endFlush(nextMs) {
    if (myFlushGen !== _flushGen) {
      return;
    }
    _isFlushing = false;
    _flushStartedMs = 0;
    if (nextMs > 0) {
      Common.SetTimeout(flushOutbox, nextMs);
    }
  }

  var batchLimit = _singleFlushRemaining > 0 ? 1 : EDGE_CFG.maxBatchSize;
  var q = "SELECT id, payload_json, attempts FROM cycle_outbox " +
          "WHERE status = 'PENDING' ORDER BY id ASC LIMIT " + batchLimit + ";";

  dbQuerySafe(q, function (qErr, rows) {
    if (myFlushGen !== _flushGen) {
      return;
    }
    if (qErr || !rows || rows.length === 0) {
      _singleFlushRemaining = 0;
      endFlush(0);
      return;
    }

    var ids = [];
    var events = [];
    var deadSqls = [];
    for (var i = 0; i < rows.length; i++) {
      var rowId = Number(rows[i].id);
      try {
        var parsedEv = JSON.parse(rows[i].payload_json);
        events.push(parsedEv);
        ids.push(rowId);
      } catch (parseErr) {
        deadSqls.push(
          "UPDATE cycle_outbox SET status='DEAD', last_error='JSON parse failed' WHERE id=" + rowId + ";"
        );
      }
    }

    if (events.length === 0) {
      if (_singleFlushRemaining > 0) {
        _singleFlushRemaining = Math.max(0, _singleFlushRemaining - deadSqls.length);
      }
      if (deadSqls.length > 0) {
        dbExecTxSafe(deadSqls, function () {
          endFlush(EDGE_CFG.flushRetryDelayMs);
        });
      } else {
        endFlush(_singleFlushRemaining > 0 ? EDGE_CFG.flushRetryDelayMs : 0);
      }
      return;
    }

    if (deadSqls.length > 0) {
      dbExecTxSafe(deadSqls, function () {});
    }

    var idList = ids.join(",");
    var ajaxHandled = false;

    try {
      Common.Ajax({
        method: "POST",
        url: EDGE_CFG.cloudUrl,
        headers: {
          "Content-Type": "application/json",
          "X-API-Key": EDGE_CFG.apiKey
        },
        data: JSON.stringify({ events: events }),
        success: function (err, res, body) {
          if (ajaxHandled || myFlushGen !== _flushGen) {
            return;
          }
          ajaxHandled = true;

          if (!err && body && body.ok === true) {
            var wasSingle = _singleFlushRemaining > 0;
            if (wasSingle) {
              _singleFlushRemaining -= 1;
            }
            var drainDelay = 0;
            if (rows.length >= batchLimit || _singleFlushRemaining > 0) {
              drainDelay = EDGE_CFG.flushRetryDelayMs;
            }
            var sqlDone = [
              "UPDATE cycle_outbox SET status='SENT', last_error=NULL WHERE id IN (" + idList + ");",
              "DELETE FROM cycle_outbox WHERE status='SENT' AND id NOT IN (" +
                "SELECT id FROM cycle_outbox WHERE status='SENT' ORDER BY id DESC LIMIT " + EDGE_CFG.keepSentRows +
              ");"
            ];
            dbExecTxSafe(sqlDone, function () {
              dbFlushSafe(function () {
                endFlush(drainDelay);
              });
            });
            return;
          }

          var errText = err ? String(err.message || err) : JSON.stringify(body || {});
          var isClientReject =
            errText.indexOf("Status Code:400") !== -1 ||
            Boolean(body && Number(body.status) === 400);

          // Poison-pill protection: split batch 400s 1-by-1 so 1 bad event never kills healthy events
          if (isClientReject && ids.length > 1) {
            _singleFlushRemaining = rows.length;
            logErr("Batch 400 split (%s rows) to isolate malformed event", String(rows.length));
            endFlush(EDGE_CFG.flushRetryDelayMs);
            return;
          }

          var nextStatusSql = "'PENDING'";
          if (isClientReject) {
            nextStatusSql = "CASE WHEN attempts >= 2 THEN 'DEAD' ELSE 'PENDING' END";
          }
          var retrySingleDelay = 0;
          if (_singleFlushRemaining > 0) {
            if (isClientReject) {
              _singleFlushRemaining -= 1;
              retrySingleDelay = _singleFlushRemaining > 0 ? EDGE_CFG.flushRetryDelayMs : 0;
            } else {
              // Network failure during single-item isolation: stop hammering, resume next 10s tick
              _singleFlushRemaining = 0;
            }
          }

          dbExecSafe(
            "UPDATE cycle_outbox SET attempts = attempts + 1, status = " + nextStatusSql +
            ", last_error = '" + sqlEsc(errText.substring(0, 180)) + "' WHERE id IN (" + idList + ");",
            function () {
              endFlush(retrySingleDelay);
            }
          );
        }
      });
    } catch (ajaxSyncErr) {
      if (!ajaxHandled) {
        ajaxHandled = true;
        dbExecSafe(
          "UPDATE cycle_outbox SET attempts = attempts + 1, status='PENDING', last_error='" +
          sqlEsc(String(ajaxSyncErr).substring(0, 180)) + "' WHERE id IN (" + idList + ");",
          function () {
            endFlush(0);
          }
        );
      } else {
        endFlush(0);
      }
    }
  });
}

// Expose shared logger on Common singleton (shared across Project Startup & Variable Change Events)
Common.__mpsLogger = {
  init: initCloudLogger,
  capture: function (stationId) { captureStationCycle(stationId, false); },
  flush: flushOutbox
};

/*
 * In Project Start Event (Event execution: Only server background):
 *   paste this script and call: Common.__mpsLogger.init();
 * In Variable Change Events (Event execution: Only server background):
 *   Modbus_1.ST1_SEQ:  if (Common.__mpsLogger) { Common.__mpsLogger.capture(1); }
 *   Modbus_2.ST2_SEQ:  if (Common.__mpsLogger) { Common.__mpsLogger.capture(2); }
 *   Modbus_3D.ST3_SEQ: if (Common.__mpsLogger) { Common.__mpsLogger.capture(3); }
 * Ensure no comment sits directly after a closing brace without a separator.
 */
 Common.__mpsLogger.init();

