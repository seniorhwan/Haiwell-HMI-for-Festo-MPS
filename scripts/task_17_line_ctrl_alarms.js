/**
 * Haiwell B7H-W Plus 100% Offline Line Control, 12-Alarm Engine & Local Alarm History
 * (Strict ES5 for Node.js v0.10.41 ARM Linux & Haiwell Cloud SCADA 3.50.x)
 *
 * Designed for the 5-page Festo MPS 3-Station HMI (Main, ST1, ST2, ST3, Alarms):
 * - 100% standalone offline operation with no remote HTTP/cloud telemetry.
 * - Global 250ms button controller (START ALL, STOP ALL, RESET ALL, ACK ALL).
 * - 2.5s safety auto-release watchdog for local momentary pushbuttons on Screens 2-4.
 * - Real-time 1s 12-alarm evaluator across RS-485 COM2 (Modbus_1, Modbus_2, Modbus_3D).
 * - Non-blocking local SQLite rolling alarm history (/local/alarm_events.sdb, max 500 rows)
 *   driving HMI_SYS.ALM_HIST_1..3 across power cycles; alarms & controls work immediately
 *   even if SQLite is still initializing or unavailable.
 */

var HMI_CFG = {
  dbPath: "/local/alarm_events.sdb",
  fastCmdTickMs: 250,          // Fast 250ms command response for START/STOP/RESET/ACK ALL
  pollTickMs: 1000,            // 1s cycle watchdog + 12-alarm engine tick
  dbWatchdogMs: 15000,         // Force-unlock SQLite FIFO queue if sqlite3 stalls
  keepAlarmRows: 500,          // Rolling retention cap in local SQLite alarm_events table
  localCoilStuckMs: 2500       // Safety auto-release if momentary HMI button misses mouseup
};

var _dbReady = false;
var _initInProgress = false;
var _dbInitFailed = false;
var _dbRetryTicks = 0;
var _workerStarted = false;
var _fastWorkerStarted = false;

// Track acknowledged overtime sequence per station so ACK ALL clears stale last-cycle overtime alarms
var _ackedOvertimeSeq = { "1": -1, "2": -1, "3": -1 };

// Guard local momentary coils against missed touch-release events
var _localCoils = [
  "Modbus_1.START", "Modbus_1.STOP", "Modbus_1.RESET",
  "Modbus_2.M_50_START", "Modbus_2.M_51_STOP", "Modbus_2.M_52_RESET",
  "Modbus_3D.M40_START", "Modbus_3D.M41_STOP", "Modbus_3D.M42_RESET"
];
var _localCoilHighSince = {};
var _globalPulseActiveUntil = 0;

// Strict FIFO SQLite operation queue with watchdog recovery
var _dbQueue = [];
var _dbBusy = false;
var _dbStartedMs = 0;
var _dbOpGen = 0;

// 12-Alarm state + sustain counters + RAM-first event ring buffer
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

function logErr(fmt, arg) {
  if (typeof Common !== "undefined" && Common.logger && Common.logger.error) {
    Common.logger.error(fmt, arg);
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
    Common.database.query(HMI_CFG.dbPath, sql, finish);
  });
}

function dbExecTxSafe(sqls, cb) {
  // Always clone array because Haiwell database.ts execTransaction mutates sqls in place
  var copySqls = sqls.slice();
  _dbEnqueue(function (done) {
    var settled = false;
    function finish(err) {
      if (settled) { return; }
      settled = true;
      done();
      if (cb) { cb(err); }
    }
    Common.database.execTransaction(HMI_CFG.dbPath, copySqls, finish);
  });
}

function checkDbWatchdog() {
  var nowMs = new Date().getTime();
  if (_dbBusy && _dbStartedMs > 0 && (nowMs - _dbStartedMs) > HMI_CFG.dbWatchdogMs) {
    logErr("dbQueue watchdog reset after %sms", String(nowMs - _dbStartedMs));
    _dbOpGen += 1;
    _dbBusy = false;
    _dbStartedMs = 0;
    _drainDbQueue();
  }
}

function sqlEsc(val) {
  return String(val).replace(/'/g, "''");
}

function pad2(n) {
  return n < 10 ? "0" + n : String(n);
}

function nowTimeStr() {
  var d = new Date();
  return pad2(d.getHours()) + ":" + pad2(d.getMinutes()) + ":" + pad2(d.getSeconds());
}

function readNum(fullName, fallback) {
  if (!fullName) {
    return fallback;
  }
  try {
    var v = Variable.GetByFullName(fullName);
    if (v === null || v === undefined || v === "") {
      return fallback;
    }
    var n = Number(v);
    if (isNaN(n)) {
      return fallback;
    }
    return Math.round(n);
  } catch (e) {
    return fallback;
  }
}

// Convert signed 16-bit register wrap (-32768..-1) safely to unsigned 16-bit (0..65535)
function readU16(fullName, fallback) {
  var n = readNum(fullName, fallback);
  if (n === fallback || n === null || n === undefined) {
    return n;
  }
  if (n < 0) {
    return n + 65536;
  }
  return n;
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

// FX3U clone PLCs (Modbus_1 ST1 & Modbus_2 ST2) have INVERTED (active-low) X inputs:
// raw === 0 means sensor is PHYSICALLY TRIGGERED/ACTIVE; raw === 1 means INACTIVE.
// Outputs (Y) on ST1/ST2 and all I/O on ST3 Delta (Modbus_3D) are active-high (1 = active).
function fxActive(fullName) {
  return readNum(fullName, -1) === 0;
}

function fxInactive(fullName) {
  return readNum(fullName, -1) === 1;
}

function isBitHigh(fullName) {
  return readNum(fullName, -1) === 1;
}

function isBitLow(fullName) {
  return readNum(fullName, -1) === 0;
}

function pulseAllPlcs(t1, t2, t3) {
  try {
    _globalPulseActiveUntil = new Date().getTime() + 600;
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

function guardStuckLocalButtons() {
  var nowMs = new Date().getTime();
  if (nowMs < _globalPulseActiveUntil) {
    return;
  }
  for (var i = 0; i < _localCoils.length; i++) {
    var tag = _localCoils[i];
    if (readNum(tag, 0) === 1) {
      if (!_localCoilHighSince[tag]) {
        _localCoilHighSince[tag] = nowMs;
      } else if ((nowMs - _localCoilHighSince[tag]) >= HMI_CFG.localCoilStuckMs) {
        try {
          Variable.SetByFullName(tag, 0);
        } catch (e) {}
        _localCoilHighSince[tag] = 0;
      }
    } else {
      _localCoilHighSince[tag] = 0;
    }
  }
}

function syncAlarmHistoryTags() {
  setSysTag("ALM_HIST_1", _almHist[0]);
  setSysTag("ALM_HIST_2", _almHist[1]);
  setSysTag("ALM_HIST_3", _almHist[2]);
}

function recordAlarmTransition(code, state, message) {
  var ts = nowTimeStr();
  var line = ts + " | " + state + " | " + message;
  _almHist.unshift(line);
  if (_almHist.length > 3) {
    _almHist.length = 3;
  }
  syncAlarmHistoryTags();
  if (_dbReady) {
    var sqls = [
      "INSERT INTO alarm_events (ts, code, state, message) VALUES ('" +
        sqlEsc(ts) + "', '" + sqlEsc(code) + "', '" + sqlEsc(state) + "', '" + sqlEsc(message) + "');",
      "DELETE FROM alarm_events WHERE id NOT IN (" +
        "SELECT id FROM alarm_events ORDER BY id DESC LIMIT " + HMI_CFG.keepAlarmRows +
      ");"
    ];
    dbExecTxSafe(sqls, function () {});
  }
}

function acknowledgeAllAlarms() {
  // Acknowledge stale last-cycle overtime registers so ACK ALL clears them cleanly
  _ackedOvertimeSeq["1"] = readU16("Modbus_1.ST1_SEQ", 0);
  _ackedOvertimeSeq["2"] = readU16("Modbus_2.ST2_SEQ", 0);
  _ackedOvertimeSeq["3"] = readU16("Modbus_3D.ST3_SEQ", 0);

  // Reset sustain counters so transient/cleared faults drop immediately
  _almState.magCnt = 0;
  _almState.vacCnt = 0;
  _almState.st1JamCnt = 0;
  _almState.st2ColCnt = 0;
  _almState.st2LiftCnt = 0;
  _almState.st2HandCnt = 0;
  _almState.st3TblCnt = 0;
  _almState.st3DrilCnt = 0;
  _almState.st3EjCnt = 0;

  recordAlarmTransition("ACK_ALL", "ACK", "Operator acknowledged alarms");
  evaluateAlarmRules();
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
  if (Number(getSysTag("ALM_ACK_CMD")) === 1) {
    setSysTag("ALM_ACK_CMD", 0);
    acknowledgeAllAlarms();
  }
}

function fastCommandTick() {
  processGlobalLineCommands();
  guardStuckLocalButtons();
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

function isUnackedOvertime(sid, curSeq, condition) {
  if (!condition || curSeq <= 0) {
    return false;
  }
  return curSeq !== _ackedOvertimeSeq[sid];
}

function evaluateAlarmRules() {
  // 1-3. PLC RS-485 Communication Offline Alarms (works 100% locally)
  var st1Off = readNum("Modbus_1._commStatus", 0) === 0;
  var st2Off = readNum("Modbus_2._commStatus", 0) === 0;
  var st3Off = readNum("Modbus_3D._commStatus", 0) === 0;

  var st1Seq = readU16("Modbus_1.ST1_SEQ", 0);
  var st2Seq = readU16("Modbus_2.ST2_SEQ", 0);
  var st3Seq = readU16("Modbus_3D.ST3_SEQ", 0);

  // 4. ST1 Magazine Empty (FX3U inverted: X0 active === 0 sustained >= 5s, matches PLC T0 K50)
  if (!st1Off && fxActive("Modbus_1.X0")) {
    _almState.magCnt += 1;
  } else {
    _almState.magCnt = 0;
  }
  var magEmpty = _almState.magCnt >= 5;

  // 5. ST1 Vacuum Fault (Y1 vacuum ON without X3 pressure active [X3===0] >= 3s)
  if (!st1Off && isBitHigh("Modbus_1.Y1") && !fxActive("Modbus_1.X3")) {
    _almState.vacCnt += 1;
  } else {
    _almState.vacCnt = 0;
  }
  var vacFault = _almState.vacCnt >= 3;

  // 6. ST1 Pusher / Swivel Arm Stuck (mid-travel >= 8s, or unacked cycle > 15s)
  var st1PushMid = fxInactive("Modbus_1.X1") && fxInactive("Modbus_1.X2");
  var st1ArmMid = fxInactive("Modbus_1.X4") && fxInactive("Modbus_1.X5");
  if (!st1Off && (st1PushMid || st1ArmMid)) {
    _almState.st1JamCnt += 1;
  } else {
    _almState.st1JamCnt = 0;
  }
  var st1Overtime = !st1Off && isUnackedOvertime("1", st1Seq, readU16("Modbus_1.ST1_TOTAL", 0) > 1500);
  var st1Timeout = _almState.st1JamCnt >= 8 || st1Overtime;

  // 7. ST2 Swivel Arm / Lifting Module Collision Conflict
  var st1AtTest = !st1Off && (fxActive("Modbus_1.X4") || isBitHigh("Modbus_1.Y3"));
  var st2LiftUp = !st2Off && (fxActive("Modbus_2.X4") || isBitHigh("Modbus_2.Y1"));
  var st2ReadyWhileUp = !st2Off && fxActive("Modbus_2.X4") && isBitHigh("Modbus_2.Y7");
  if ((st1AtTest && st2LiftUp) || st2ReadyWhileUp) {
    _almState.st2ColCnt += 1;
  } else {
    _almState.st2ColCnt = 0;
  }
  var st2Collision = _almState.st2ColCnt >= 1;

  // 8. ST2 Lift / Pusher Jam (lift mid-travel >= 5s, Y0&Y1 conflict, or pusher extended/unretracted >= 5s)
  var st2LiftMid = fxInactive("Modbus_2.X4") && fxInactive("Modbus_2.X5");
  var st2LiftConflict = isBitHigh("Modbus_2.Y0") && isBitHigh("Modbus_2.Y1");
  var st2PusherStuck = isBitHigh("Modbus_2.Y2") || fxInactive("Modbus_2.X6");
  if (!st2Off && (st2LiftMid || st2LiftConflict || st2PusherStuck)) {
    _almState.st2LiftCnt += 1;
  } else {
    _almState.st2LiftCnt = 0;
  }
  var st2LiftFault = _almState.st2LiftCnt >= 5;

  // 9. ST2 Handoff / Chute Jam (item at X0 & lift down X5 >= 12s, or unacked pre-wait > 10s / cycle > 15s)
  if (!st2Off && fxActive("Modbus_2.X0") && fxActive("Modbus_2.X5")) {
    _almState.st2HandCnt += 1;
  } else {
    _almState.st2HandCnt = 0;
  }
  var st2Overtime = !st2Off && isUnackedOvertime(
    "2",
    st2Seq,
    readU16("Modbus_2.ST2_PREWAIT", 0) > 1000 || readU16("Modbus_2.ST2_TOTAL", 0) > 1500
  );
  var st2HandoffJam = _almState.st2HandCnt >= 12 || st2Overtime;

  // 10. ST3 Turntable Stuck (ONLY when Y_1 rotating >= 4s without finishing, or unacked ST3_S1 > 3.0s)
  if (!st3Off && isBitHigh("Modbus_3D.Y_1")) {
    _almState.st3TblCnt += 1;
  } else {
    _almState.st3TblCnt = 0;
  }
  var st3TblOvertime = !st3Off && isUnackedOvertime("3", st3Seq, readU16("Modbus_3D.ST3_S1", 0) > 300);
  var st3TableJam = _almState.st3TblCnt >= 4 || st3TblOvertime;

  // 11. ST3 Drill Fault / Turntable Interlock (Y1 rotating while drill not at X3 top, Y2&Y3 conflict, or mid-travel >= 4s)
  var st3DrillCrash = !st3Off && isBitHigh("Modbus_3D.Y_1") && isBitLow("Modbus_3D.X_3");
  var st3DrillConflict = !st3Off && isBitHigh("Modbus_3D.Y_2") && isBitHigh("Modbus_3D.Y_3");
  var st3DrillMid = !st3Off && isBitLow("Modbus_3D.X_3") && isBitLow("Modbus_3D.X_4");
  if (st3DrillMid) {
    _almState.st3DrilCnt += 1;
  } else {
    _almState.st3DrilCnt = 0;
  }
  var st3DrillFault = st3DrillCrash || st3DrillConflict || _almState.st3DrilCnt >= 4;

  // 12. ST3 Ejector / Cycle Jam (Y6 stuck ON >= 3s, or unacked eject > 2.5s / cycle > 25s)
  if (!st3Off && isBitHigh("Modbus_3D.Y_6")) {
    _almState.st3EjCnt += 1;
  } else {
    _almState.st3EjCnt = 0;
  }
  var st3EjOvertime = !st3Off && isUnackedOvertime(
    "3",
    st3Seq,
    readU16("Modbus_3D.ST3_S8", 0) > 250 || readU16("Modbus_3D.ST3_TOTAL", 0) > 2500
  );
  var st3EjectJam = _almState.st3EjCnt >= 3 || st3EjOvertime;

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

  setSysTag("ALM_ACTIVE_COUNT", activeCount);
  setSysTag("ALM_ANY_ACTIVE", activeCount > 0 ? 1 : 0);
  setSysTag("ALM_LAST_MSG", lastMsg);
}

function workerTick() {
  checkDbWatchdog();
  evaluateAlarmRules();

  if (!_dbReady && _dbInitFailed && !_initInProgress) {
    _dbRetryTicks += 1;
    if (_dbRetryTicks >= 10) {
      _dbRetryTicks = 0;
      initAlarmHistoryDb();
    }
  }
}

function initAlarmHistoryDb() {
  if (_dbReady || _initInProgress) {
    return;
  }
  if (typeof Common === "undefined" || !Common.database || !Common.database.createDatabase) {
    _dbInitFailed = true;
    return;
  }
  _initInProgress = true;
  _dbInitFailed = false;

  _dbEnqueue(function (done) {
    Common.database.createDatabase(HMI_CFG.dbPath, function (createErr) {
      var msg = createErr ? String(createErr.message || createErr) : "";
      if (createErr && msg.indexOf("database exists") === -1) {
        _initInProgress = false;
        _dbInitFailed = true;
        logErr("createDatabase failed: %s", msg);
        done();
        return;
      }
      done();

      var ddl = [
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
          _dbInitFailed = true;
          logErr("init alarm_events table failed: %s", String(sqlErr));
          return;
        }
        // Backfill empty ("---") boot history slots with persisted SQLite rows,
        // without overwriting fresher boot-time alarm transitions already in RAM.
        dbQuerySafe("SELECT ts, state, message FROM alarm_events ORDER BY id DESC LIMIT 3;", function (qErr, rows) {
          if (!qErr && rows && rows.length > 0) {
            var currentLines = [];
            for (var i = 0; i < _almHist.length; i++) {
              if (_almHist[i] && _almHist[i] !== "---") {
                currentLines.push(_almHist[i]);
              }
            }
            for (var r = 0; r < rows.length && currentLines.length < 3; r++) {
              currentLines.push(String(rows[r].ts || "") + " | " + String(rows[r].state || "") + " | " + String(rows[r].message || ""));
            }
            while (currentLines.length < 3) {
              currentLines.push("---");
            }
            _almHist = currentLines.slice(0, 3);
            syncAlarmHistoryTags();
          }
          _initInProgress = false;
          _dbReady = true;
        });
      });
    });
  });
}

function initHmiEngine() {
  if (!_fastWorkerStarted) {
    _fastWorkerStarted = true;
    Common.SetInterval(fastCommandTick, HMI_CFG.fastCmdTickMs);
  }
  if (!_workerStarted) {
    _workerStarted = true;
    Common.SetInterval(workerTick, HMI_CFG.pollTickMs);
  }
  syncAlarmHistoryTags();
  fastCommandTick();
  evaluateAlarmRules();
  initAlarmHistoryDb();
}

Common.__mpsHmi = {
  init: initHmiEngine
};

Common.__mpsHmi.init();

