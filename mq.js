/* Минимальный MQTT 3.1.1 клиент поверх WebSocket: connect, subscribe, publish (QoS 0), ping, автопереподключение.
   Экран ведущего и телефоны обмениваются через публичный брокер сообщений; свой сервер не нужен. */
(function (g) {
  "use strict";
  var BROKERS = g.MQ_BROKERS || [
    "wss://mqtt.eclipseprojects.io/mqtt",
    "wss://broker.emqx.io:8084/mqtt",
    "wss://broker.hivemq.com:8884/mqtt"
  ];
  try { var t = new URLSearchParams(location.search).get("mq"); if (t) BROKERS = [t]; } catch (e) {}
  var enc = new TextEncoder(), dec = new TextDecoder();
  function str(s) { var b = enc.encode(s); var a = [b.length >> 8, b.length & 255]; for (var i = 0; i < b.length; i++) a.push(b[i]); return a; }
  function pkt(head, body) { var len = [], n = body.length; do { var d = n % 128; n = Math.floor(n / 128); if (n > 0) d |= 128; len.push(d); } while (n > 0); return new Uint8Array([head].concat(len, body)); }

  /* opts: {broker: номер брокера, id: строка, onMsg(topic, obj), onStatus("online"|"offline")} */
  function open(opts) {
    var ws = null, buf = new Uint8Array(0), subs = [], alive = false, closed = false, ping = 0, pid = 1, retry = 0, firstCb = null;
    var api = {
      broker: opts.broker,
      online: function () { return alive; },
      sub: function (topic) { if (subs.indexOf(topic) < 0) subs.push(topic); if (alive) sendSub(topic); },
      pub: function (topic, obj, retain) { if (!alive) return false; var body = str(topic); var p = enc.encode(JSON.stringify(obj)); for (var i = 0; i < p.length; i++) body.push(p[i]); try { ws.send(pkt(retain ? 0x31 : 0x30, body)); return true; } catch (e) { return false; } },
      close: function () { closed = true; clearInterval(ping); try { ws.close(); } catch (e) {} }
    };
    function sendSub(topic) { var body = [pid >> 8, pid & 255].concat(str(topic), [0]); pid = pid % 65000 + 1; try { ws.send(pkt(0x82, body)); } catch (e) {} }
    function status(s) { if (opts.onStatus) try { opts.onStatus(s); } catch (e) {} }
    function feed(chunk) {
      var nb = new Uint8Array(buf.length + chunk.length); nb.set(buf); nb.set(chunk, buf.length); buf = nb;
      for (;;) {
        if (buf.length < 2) return;
        var mul = 1, len = 0, i = 1, d;
        do { if (i >= buf.length) return; d = buf[i++]; len += (d & 127) * mul; mul *= 128; } while (d & 128);
        if (buf.length < i + len) return;
        var type = buf[0] >> 4, flags = buf[0] & 15, body = buf.subarray(i, i + len); buf = buf.slice(i + len);
        if (type === 2) { if (body[1] === 0) { alive = true; retry = 0; subs.forEach(sendSub); status("online"); if (firstCb) { firstCb(true); firstCb = null; } } }
        else if (type === 3) {
          var tl = (body[0] << 8) | body[1], topic = dec.decode(body.subarray(2, 2 + tl)), off = 2 + tl; if ((flags >> 1) & 3) off += 2;
          var obj = null; try { obj = JSON.parse(dec.decode(body.subarray(off))); } catch (e) {}
          if (obj !== null && opts.onMsg) try { opts.onMsg(topic, obj); } catch (e) {}
        }
      }
    }
    function connect() {
      if (closed) return;
      try { ws = new WebSocket(BROKERS[opts.broker], "mqtt"); } catch (e) { fail(); return; }
      ws.binaryType = "arraybuffer"; buf = new Uint8Array(0);
      ws.onopen = function () { var body = str("MQTT").concat([4, 2, 0, 60], str(opts.id)); ws.send(pkt(0x10, body)); };
      ws.onmessage = function (ev) { if (ev.data instanceof ArrayBuffer) feed(new Uint8Array(ev.data)); };
      ws.onclose = ws.onerror = function () { if (ws) { ws.onclose = ws.onerror = null; } fail(); };
      clearInterval(ping); ping = setInterval(function () { if (alive) try { ws.send(new Uint8Array([0xC0, 0])); } catch (e) {} }, 25000);
    }
    function fail() { var was = alive; alive = false; if (was) status("offline"); if (firstCb) { firstCb(false); firstCb = null; closed = true; return; } if (!closed) { retry = Math.min(retry + 1, 6); setTimeout(connect, 600 * retry); } }
    return new Promise(function (resolve) {
      var done = false; firstCb = function (ok) { if (done) return; done = true; resolve(ok ? api : null); };
      setTimeout(function () { if (!done) { done = true; firstCb = null; closed = true; try { ws.close(); } catch (e) {} resolve(null); } }, opts.timeout || 6000);
      connect();
    });
  }
  /* Подключается ко всем брокерам сразу и берёт тот, что ответил первым; остальные закрывает. */
  function first(opts) {
    return new Promise(function (resolve) {
      var left = BROKERS.length, won = false;
      BROKERS.forEach(function (_, i) {
        open(Object.assign({}, opts, { broker: i, id: opts.id + "-" + i })).then(function (c) {
          left--;
          if (c && !won) { won = true; resolve(c); }
          else if (c) c.close();
          else if (!left && !won) resolve(null);
        });
      });
    });
  }
  g.MQ = { open: open, first: first, count: function () { return BROKERS.length; } };
})(window);
