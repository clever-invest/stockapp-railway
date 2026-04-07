require('dotenv').config();
const WebSocket = require('ws');
const { createClient } = require('@supabase/supabase-js');
const fs = require('fs');
const express = require('express');

const SUPABASE_URL = process.env.SUPABASE_URL;
const SERVICE_ROLE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY;
const KIS_APP_KEY = process.env.KIS_APP_KEY;
const KIS_SECRET = process.env.KIS_SECRET;
const KIS_WS_URL = 'ws://ops.koreainvestment.com:21000';
const KIS_REST_URL = 'https://openapi.koreainvestment.com:9443';
const KEY_FILE = './approval_key.txt';
const BROADCAST_INTERVAL = 500;
const SESSION_SIZE = 41;

const ADMIN_API_URL = process.env.ADMIN_API_URL || '';
const PICK_ALERT_THRESHOLDS = [10, 20, 30];

// ── 쿠프마케팅 설정
const COOP_CODE = process.env.COOP_CLIENT_CODE;
const COOP_PASS = process.env.COOP_PASSWORD;
const COOP_DOCCODE = process.env.COOP_DOCCODE;
const COOP_BASE = process.env.COOP_BASE_URL;
const WORKER_SECRET = process.env.WORKER_SECRET;

const supabase = createClient(SUPABASE_URL, SERVICE_ROLE_KEY);

// userId -> { stockCode -> {openingPrice, notified: {10:bool,20:bool,30:bool} } }
const userPickState = new Map();

// code -> [{operatorId, userId, openingPrice, pickKey}]
const stockPickSubscribers = new Map();

let approvalKey = null;
let sessions = [];

// ── 메모리 캐시
const priceCache = new Map();

// ── 서버 시간 조회
const getServerTime = async () => {
  try {
    const res = await fetch(`${SUPABASE_URL}/rest/v1/rpc/now`, {
      headers: {
        'apikey': SERVICE_ROLE_KEY,
        'Authorization': `Bearer ${SERVICE_ROLE_KEY}`,
      },
    });
    const data = await res.json();
    return new Date(data);
  } catch (e) {
    console.warn('⚠️ 서버 시간 조회 실패, 한국 로컬 시간 사용');
    return new Date(new Date().toLocaleString('en-US', { timeZone: 'Asia/Seoul' }));
  }
};

// ── 구독 종목 조회
const fetchSubscribeCodes = async () => {
  const serverTime = await getServerTime();
  const today = serverTime.toLocaleDateString('sv-SE', { timeZone: 'Asia/Seoul' });

  const { data, error } = await supabase
    .from('stock_daily_prices')
    .select('stock_id')
    .eq('date', today);

  if (error || !data || data.length === 0) {
    console.log('📭 오늘 stock_daily_prices 데이터 없음');
    return [];
  }

  const codes = [...new Set(data.map(r => r.stock_id).filter(Boolean))];
  console.log(`📋 구독 종목 (${codes.length}개):`, codes);
  return codes;
};

// ── 접속키 발급 (파일 캐시)
const getApprovalKey = async () => {
  if (fs.existsSync(KEY_FILE)) {
    const saved = fs.readFileSync(KEY_FILE, 'utf-8').trim();
    if (saved) {
      const [key, savedAt] = saved.split('|');
      const issuedAt = savedAt ? parseInt(savedAt, 10) : 0;
      const ageHours = (Date.now() - issuedAt) / (1000 * 60 * 60);

      if (key && ageHours < 23) {
        console.log(`🔑 저장된 접속키 재사용 (${ageHours.toFixed(1)}시간 경과)`);
        return key;
      }
      console.log('🔑 접속키 만료 → 재발급');
    }
  }

  const res = await fetch(`${KIS_REST_URL}/oauth2/Approval`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      grant_type: 'client_credentials',
      appkey: KIS_APP_KEY,
      secretkey: KIS_SECRET,
    }),
  });
  const data = await res.json();
  if (!data.approval_key) throw new Error('접속키 발급 실패: ' + JSON.stringify(data));

  fs.writeFileSync(KEY_FILE, `${data.approval_key}|${Date.now()}`);
  console.log('🔑 접속키 발급 완료 (저장됨)');
  return data.approval_key;
};

// ── 데이터 파싱
const parseKisData = (raw) => {
  try {
    if (raw === 'PINGPONG') return null;
    if (raw.startsWith('{')) return null;
    const parts = raw.split('|');
    if (parts.length < 4 || parts[1] !== 'H0STCNT0') return null;
    const fields = parts[3].split('^');
    const code = fields[0];
    const price = parseInt(fields[2] || '0');
    const sign = fields[3];
    const rawRate = parseFloat(fields[5] || '0');
    const changeRate = (sign === '4' || sign === '5') ? -Math.abs(rawRate) : Math.abs(rawRate);
    if (!code || price <= 0) return null;
    return { code, price, changeRate };
  } catch (e) {
    return null;
  }
};

// ── Admin push API 호출
const sendPushToUsers = async (userIds, title, body, screen = 'MyPick') => {
  if (!ADMIN_API_URL || !Array.isArray(userIds) || userIds.length === 0) return;

  try {
    await fetch(`${ADMIN_API_URL}/api/admin/push`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        title,
        body,
        target: 'user_ids',
        user_ids: userIds,
        screen,
      }),
    });
  } catch (e) {
    console.error('❌ Market-worker 푸시 전송 실패:', e.message);
  }
};

// ── 오늘 픽 구독 목록 로드
const loadTodayPickSubscribers = async () => {
  try {
    const serverTime = await getServerTime();
    const today = serverTime.toLocaleDateString('sv-SE', { timeZone: 'Asia/Seoul' });

    const { data: selections, error: selectionError } = await supabase
      .from('selections')
      .select('user_id, pick1_stock_id, pick1_opening_price, pick2_stock_id, pick2_opening_price, pick3_stock_id, pick3_opening_price')
      .eq('date', today);

    if (selectionError) {
      console.error('❌ selections 로딩 실패:', selectionError.message);
      return;
    }

    const userIds = [...new Set((selections || []).map(s => s.user_id))].filter(Boolean);
    if (userIds.length === 0) return;

    const { data: users, error: userError } = await supabase
      .from('users')
      .select('id, pick_notifications')
      .in('id', userIds)
      .eq('pick_notifications', true);

    if (userError) {
      console.error('❌ users 로딩 실패:', userError.message);
      return;
    }

    const activeUserIds = new Set((users || []).map(u => u.id));

    userPickState.clear();
    stockPickSubscribers.clear();

    (selections || []).forEach((sel) => {
      if (!activeUserIds.has(sel.user_id)) return;

      const picks = [
        { key: 'pick1', code: sel.pick1_stock_id, open: sel.pick1_opening_price },
        { key: 'pick2', code: sel.pick2_stock_id, open: sel.pick2_opening_price },
        { key: 'pick3', code: sel.pick3_stock_id, open: sel.pick3_opening_price },
      ];

      picks.forEach(({ key, code, open }) => {
        if (!code || !open || open <= 0) return;

        const subscribed = stockPickSubscribers.get(code) || [];
        subscribed.push({ userId: sel.user_id, code, open, key });
        stockPickSubscribers.set(code, subscribed);

        const userState = userPickState.get(sel.user_id) || {};
        userState[code] = userState[code] || { notified: { 10: false, 20: false, 30: false }, openingPrice: open };
        userPickState.set(sel.user_id, userState);
      });
    });

    console.log(`📡 오늘 픽 구독자 로딩 완료: ${stockPickSubscribers.size} 종목`);
  } catch (e) {
    console.error('❌ loadTodayPickSubscribers 오류:', e.message);
  }
};

// ── 픽 목표가 도달 체크 & 푸시 전송
const checkPickAlert = async (code, currentRate) => {
  const subscribers = stockPickSubscribers.get(code);
  if (!subscribers || subscribers.length === 0) return;

  const notifyByUser = new Map();

  subscribers.forEach((entry) => {
    const userState = userPickState.get(entry.userId);
    if (!userState || !userState[code]) return;

    const percent = Number(currentRate.toFixed(2));

    PICK_ALERT_THRESHOLDS.forEach((threshold) => {
      const alreadyNotified = userState[code].notified[threshold];
      if (percent >= threshold && !alreadyNotified) {
        userState[code].notified[threshold] = true;
        userPickState.set(entry.userId, userState);

        const key = entry.userId;
        const existing = notifyByUser.get(key) || [];
        existing.push({ threshold, code, currentRate: percent });
        notifyByUser.set(key, existing);
      }
    });
  });

  if (notifyByUser.size === 0) return;

  for (const [userId, alerts] of notifyByUser) {
    const maxThreshold = Math.max(...alerts.map(a => a.threshold));
    const payload = alerts.map(a => `${a.threshold}%: ${a.currentRate.toFixed(2)}%`).join(', ');
    const title = `픽 종목 ${code}이 ${maxThreshold}% 이상 상승했습니다`;
    const body = `${code} 실시간 상승률 ${payload}`;
    await sendPushToUsers([userId], title, body, 'MyPick');
  }
};

// ── 주기적 리로드 (매 2분)
setInterval(async () => {
  await loadTodayPickSubscribers();
}, 120000);

// 초기 로드
loadTodayPickSubscribers();

// ── Supabase Broadcast
const broadcast = async (updates) => {
  if (updates.length === 0) return;
  try {
    const res = await fetch(`${SUPABASE_URL}/realtime/v1/api/broadcast`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'apikey': SERVICE_ROLE_KEY,
        'Authorization': `Bearer ${SERVICE_ROLE_KEY}`,
      },
      body: JSON.stringify({
        messages: updates.map(payload => ({
          topic: 'stocks',
          event: 'price',
          payload,
        })),
      }),
    });
    if (!res.ok) {
      console.error('❌ Broadcast 실패:', res.status, await res.text());
    }
  } catch (e) {
    console.error('❌ Broadcast 에러:', e.message);
  }
};

// ── 500ms 배치 브로드캐스트
const startBatchBroadcast = () => {
  setInterval(async () => {
    if (priceCache.size === 0) return;
    const updates = Array.from(priceCache.values());
    priceCache.clear();
    console.log(`📤 Broadcast ${updates.length}개 종목`);
    await broadcast(updates);
  }, BROADCAST_INTERVAL);
};

// ── 세션별 KIS WebSocket 연결
const connectSession = (codes, sessionIndex) => {
  const ws = new WebSocket(KIS_WS_URL);

  ws.on('open', () => {
    console.log(`✅ 세션 ${sessionIndex + 1} 연결됨 (${codes.length}개)`);
    codes.forEach(code => {
      if (!approvalKey || ws.readyState !== WebSocket.OPEN) return;
      ws.send(JSON.stringify({
        header: {
          approval_key: approvalKey,
          custtype: 'P',
          tr_type: '1',
          'content-type': 'utf-8',
        },
        body: { input: { tr_id: 'H0STCNT0', tr_key: code } },
      }));
      console.log(`📡 세션${sessionIndex + 1} 구독: ${code}`);
    });
  });

  ws.on('message', async (data) => {
    const raw = data.toString();
    if (raw === 'PINGPONG') { ws.send('PINGPONG'); return; }
    const parsed = parseKisData(raw);
    if (parsed) {
      priceCache.set(parsed.code, parsed);
      await checkPickAlert(parsed.code, parsed.changeRate);
    }
  });

  ws.on('close', (code) => {
    console.log(`🔌 세션 ${sessionIndex + 1} 종료(${code}) → 5초 후 재연결`);
    setTimeout(() => connectSession(codes, sessionIndex), 5000);
  });

  ws.on('error', (err) => {
    console.error(`❌ 세션 ${sessionIndex + 1} 에러:`, err.message);
  });

  return ws;
};

// ── 전체 연결
const connectKIS = async () => {
  try {
    if (!approvalKey) approvalKey = await getApprovalKey();

    const codes = await fetchSubscribeCodes();
    if (codes.length === 0) {
      console.log('📭 구독할 종목 없음 → 1분 후 재시도');
      setTimeout(connectKIS, 60 * 1000);
      return;
    }

    const chunks = [];
    for (let i = 0; i < codes.length; i += SESSION_SIZE) {
      chunks.push(codes.slice(i, i + SESSION_SIZE));
    }
    console.log(`📡 총 ${codes.length}개 종목 → ${chunks.length}개 세션으로 분할`);
    sessions = chunks.map((chunk, i) => connectSession(chunk, i));

  } catch (err) {
    console.error('❌ 연결 실패:', err.message);
    setTimeout(connectKIS, 5000);
  }
};

// ────────────────────────────────────────────
// 쿠프마케팅 연동
// ────────────────────────────────────────────

// ── XML 파싱 헬퍼
const parseXml = (xml, tag) =>
  xml.match(new RegExp(`<${tag}>(.*?)<\/${tag}>`))?.[1] ?? null;

// ── 상품 동기화
const syncCouponProducts = async () => {
  try {
    console.log('🎫 쿠프마케팅 상품 동기화 시작');

    const listRes = await fetch(
      `${COOP_BASE}/serviceapi.asmx/ServiceCouponList`
      + `?CODE=${COOP_CODE}&PASS=${COOP_PASS}&DOCCODE=${COOP_DOCCODE}`
    );
    const listXml = await listRes.text();
    console.log('상품 목록 응답:', listXml);

    const resultCode = parseXml(listXml, 'RESULTCODE');
    if (resultCode !== '00') {
      throw new Error(`상품 목록 조회 실패 - 응답코드: ${resultCode}`);
    }

    const couponCodes = [...listXml.matchAll(/<COUPONCODE>(.*?)<\/COUPONCODE>/g)]
      .map(m => m[1]);
    const useYns = [...listXml.matchAll(/<USE_YN>(.*?)<\/USE_YN>/g)]
      .map(m => m[1]);

    console.log(`📋 ${couponCodes.length}개 상품 처리 중`);

    for (let i = 0; i < couponCodes.length; i++) {
      const code = couponCodes[i];
      const useYn = useYns[i];

      try {
        const infoRes = await fetch(
          `${COOP_BASE}/serviceapi.asmx/ServiceCouponInfo`
          + `?CODE=${COOP_CODE}&PASS=${COOP_PASS}&COUPONCODE=${code}`
        );
        const infoXml = await infoRes.text();

        const adjPrice = parseInt(parseXml(infoXml, 'ADJ_PRICE') ?? '0');

        await supabase.from('coupon_products').upsert({
          coop_coupon_code: code,
          comp_name:        parseXml(infoXml, 'COMP_NAME'),
          comp_code:        parseXml(infoXml, 'COMP_CODE'),
          menu_code:        parseXml(infoXml, 'MENU_CODE'),
          coupon_name:      parseXml(infoXml, 'COUPONNAME'),
          use_price:        parseInt(parseXml(infoXml, 'USEPRICE') ?? '0'),
          sel_price:        parseInt(parseXml(infoXml, 'SEL_PRICE') ?? '0'),
          adj_price:        adjPrice,
          use_area:         parseXml(infoXml, 'USE_AREA'),
          use_limit:        parseXml(infoXml, 'USE_LIMIT'),
          use_note:         parseXml(infoXml, 'USE_NOTE'),
          use_term:         parseInt(parseXml(infoXml, 'USE_TERM') ?? '0'),
          tax_yn:           parseXml(infoXml, 'TAX_YN'),
          vat_yn:           parseXml(infoXml, 'VAT_YN_'),
          outtype:          parseXml(infoXml, 'OUTTYPE'),
          use_yn:           useYn,
          basic_img:        parseXml(infoXml, 'BASIC_IMG'),
          view_img1:        parseXml(infoXml, 'VIEW_IMG1'),
          view_img2:        parseXml(infoXml, 'VIEW_IMG2'),
          view_img3:        parseXml(infoXml, 'VIEW_IMG3'),
          det_img:          parseXml(infoXml, 'DET_IMG'),
          points_required:  adjPrice,
          is_active:        useYn === 'Y',
          synced_at:        new Date().toISOString(),
        }, { onConflict: 'coop_coupon_code' });

        console.log(`✅ ${code} 동기화 완료`);
      } catch (e) {
        console.error(`❌ ${code} 실패:`, e.message);
      }

      await new Promise(r => setTimeout(r, 300));
    }

    console.log('🎉 상품 동기화 완료');
  } catch (e) {
    console.error('❌ 상품 동기화 오류:', e.message);
  }
};

// ── 매일 새벽 3시 동기화 스케줄
const scheduleSyncProducts = () => {
  const now = new Date();
  const next3am = new Date();
  next3am.setHours(3, 0, 0, 0);
  if (next3am <= now) next3am.setDate(next3am.getDate() + 1);

  const msUntil3am = next3am - now;
  console.log(`⏰ 다음 상품 동기화 예정: ${next3am.toLocaleString('ko-KR')}`);

  setTimeout(() => {
    syncCouponProducts();
    setInterval(syncCouponProducts, 24 * 60 * 60 * 1000);
  }, msUntil3am);
};

// ── Express HTTP 서버
const app = express();
app.use(express.json());

// 헬스체크
app.get('/health', (_, res) => {
  res.json({ status: 'ok', timestamp: new Date().toISOString() });
});

// 쿠폰 발급 엔드포인트
app.post('/issue-coupon', async (req, res) => {
  // 인증
  const authHeader = req.headers['authorization'];
  if (authHeader !== `Bearer ${WORKER_SECRET}`) {
    return res.status(401).json({ error: '인증 실패' });
  }

  const { userId, couponCode, seqNumber } = req.body;
  if (!userId || !couponCode || !seqNumber) {
    return res.status(400).json({ error: '필수 파라미터 누락' });
  }

  try {
    const url = `${COOP_BASE}/serviceapi.asmx/ServiceCouponCreate`
      + `?CODE=${COOP_CODE}&PASS=${COOP_PASS}`
      + `&COUPONCODE=${couponCode}`
      + `&SEQNUMBER=${seqNumber}`;

    const coopRes = await fetch(url);
    const xml = await coopRes.text();
    console.log(`🎫 쿠폰 발급 응답 (${couponCode}):`, xml);

    const resultCode = parseXml(xml, 'RESULTCODE');
    const couponNumber = parseXml(xml, 'COUPONNUMBER');

    if (resultCode !== '00' || !couponNumber) {
      return res.status(400).json({ error: resultCode });
    }

    return res.json({ couponNumber });
  } catch (e) {
    console.error('❌ 쿠폰 발급 오류:', e.message);
    return res.status(500).json({ error: e.message });
  }
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`🚀 HTTP 서버 시작 (포트 ${PORT})`));

// ────────────────────────────────────────────
// 시작
// ────────────────────────────────────────────
console.log('🚀 Market Worker 시작');
startBatchBroadcast();
connectKIS();
syncCouponProducts();       // 시작 시 즉시 1회 동기화
scheduleSyncProducts();     // 매일 새벽 3시 스케줄 등록