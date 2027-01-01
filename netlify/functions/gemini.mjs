// TopIdeas Gemini US Proxy v3 — Netlify Function with Response Streaming
// Sends CORS headers + heartbeat immediately to beat 10s sync timeout on heavy PDF batches!
const CORS_HEADERS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type, x-goog-api-key',
  'Access-Control-Max-Age': '86400',
  'Cache-Control': 'no-store'
};

function jsonRes(obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { ...CORS_HEADERS, 'Content-Type': 'application/json; charset=utf-8' }
  });
}

export default async (req) => {
  const region = process.env.AWS_REGION || process.env.NETLIFY_REGION || 'us-east-1';

  if (req.method === 'OPTIONS') {
    return new Response(null, { status: 204, headers: CORS_HEADERS });
  }

  if (req.method === 'GET') {
    return jsonRes({
      ok: true,
      ver: 3,
      streaming: true,
      service: 'TopIdeas Gemini US Proxy',
      region,
      ts: Date.now()
    });
  }

  if (req.method !== 'POST') {
    return jsonRes({ error: { message: 'Method not allowed' } }, 405);
  }

  let body;
  try {
    const rawTxt = await req.text();
    body = JSON.parse(rawTxt);
  } catch (_) {
    return jsonRes({ error: { message: 'Invalid JSON request body' } }, 400);
  }

  const apiKey = String(body.apiKey || req.headers.get('x-goog-api-key') || '').trim();
  const action = String(body.action || 'generate').trim();
  const model  = String(body.model || 'gemini-2.5-flash').trim().replace(/^models\//i, '');

  if (!apiKey) {
    return jsonRes({ error: { message: 'Missing Gemini API key' } }, 400);
  }

  const isAq = /^AQ\./i.test(apiKey);

  // Action 1: List active models available for this key
  if (action === 'list_models') {
    try {
      const r = await fetch('https://generativelanguage.googleapis.com/v1beta/models?pageSize=100', {
        method: 'GET',
        headers: { 'x-goog-api-key': apiKey }
      });
      const data = await r.json().catch(() => null);
      if (!r.ok) {
        return jsonRes({ ok: false, region, status: r.status, error: data?.error || { message: `HTTP ${r.status}` } }, r.status);
      }
      const models = (data?.models || [])
        .filter(m => Array.isArray(m.supportedGenerationMethods) && m.supportedGenerationMethods.includes('generateContent'))
        .map(m => String(m.name || '').replace(/^models\//, ''))
        .filter(n => n.startsWith('gemini-'));
      return jsonRes({ ok: true, region, models });
    } catch (err) {
      return jsonRes({ ok: false, region, error: { message: String(err?.message || 'Upstream fetch error') } }, 502);
    }
  }

  // Action 2: Streamed response with leading JSON whitespace heartbeat so Netlify NEVER 504s at 10s!
  const payload = body.payload || {};
  const enc = new TextEncoder();

  const stream = new ReadableStream({
    async start(controller) {
      // Flush 1 space byte immediately so response headers + CORS go out in <50ms!
      try { controller.enqueue(enc.encode(' ')); } catch (_) {}
      const pulse = setInterval(() => {
        try { controller.enqueue(enc.encode(' ')); } catch (_) {}
      }, 2500);

      const callUpstream = async (url, useHeader) => {
        const headers = { 'Content-Type': 'application/json' };
        if (useHeader) headers['x-goog-api-key'] = apiKey;
        const r = await fetch(url, {
          method: 'POST',
          headers,
          body: JSON.stringify(payload)
        });
        const text = await r.text();
        let dec = null;
        try { dec = JSON.parse(text); } catch (_) { dec = { error: { message: text.slice(0, 300) || `HTTP ${r.status}` } }; }
        return { ok: r.ok, status: r.status, dec };
      };

      try {
        let res = await callUpstream(
          `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent`,
          true
        );

        if (!res.ok && isAq && [400, 401, 403, 404].includes(res.status)) {
          const r2 = await callUpstream(
            `https://aiplatform.googleapis.com/v1/publishers/google/models/${encodeURIComponent(model)}:generateContent?key=${encodeURIComponent(apiKey)}`,
            false
          );
          if (r2.ok) res = r2;
        }

        const out = (res.dec && typeof res.dec === 'object')
          ? { ...res.dec, _httpStatus: res.status, _proxyRegion: region, _usedModel: model }
          : { _httpStatus: res.status, _proxyRegion: region, _usedModel: model };
        controller.enqueue(enc.encode(JSON.stringify(out)));
      } catch (err) {
        const errObj = {
          _httpStatus: 502,
          _proxyRegion: region,
          error: { message: 'Proxy upstream error: ' + String(err?.message || err) }
        };
        controller.enqueue(enc.encode(JSON.stringify(errObj)));
      } finally {
        clearInterval(pulse);
        try { controller.close(); } catch (_) {}
      }
    }
  });

  return new Response(stream, {
    status: 200,
    headers: { ...CORS_HEADERS, 'Content-Type': 'application/json; charset=utf-8' }
  });
};
