// A small market with a few traders, to have something to look at.
//
//   k6 run k6/market.js
//   k6 run -e DURATION=30m k6/market.js
import { sleep } from 'k6';
import http from 'k6/http';
import { BASE, send } from './lib.js';

export const options = {
  scenarios: {
    traders: { executor: 'constant-vus', exec: 'trade', vus: 6, duration: __ENV.DURATION || '10m' },
    sellers: { executor: 'constant-vus', exec: 'sell', vus: 1, duration: __ENV.DURATION || '10m' },
  },
};

const NAMES = ['mara', 'theo', 'ines', 'kofi', 'yuki', 'lars', 'nadia', 'omar'];
const ITEMS = [
  ['Leica M6 rangefinder, 1984', 'electronics', 185000, 'Serviced last year. Meter works, light brassing on the edges.'],
  ['Omega Speedmaster Professional', 'fashion', 420000, 'Hesalite crystal, box and papers.'],
  ['Porsche 911 Carrera, 1987', 'vehicles', 6800000, 'G50 gearbox, 148,000 km, two owners.'],
  ['Harbour at dusk, oil on canvas', 'art', 95000, '60 x 80 cm, signed, framed.'],
  ['First edition sci-fi paperbacks', 'collectibles', 24000, 'Twelve volumes, good condition.'],
  ['Moog Minimoog Model D', 'electronics', 510000, 'Restored, stays in tune.'],
  ['Eames lounge chair', 'other', 330000, 'Rosewood, new cushions.'],
  ['Vespa 150, 1962', 'vehicles', 390000, 'Runs, needs paint.'],
  ['Studio ceramics, set of five', 'art', 18000, 'Ash glaze, small chip on one bowl.'],
  ['Mechanical chess clock', 'collectibles', 6500, 'Works, made in the 1960s.'],
  ['Raw denim jacket', 'fashion', 14000, 'Size M, worn twice.'],
  ['Reel-to-reel tape recorder', 'electronics', 78000, 'New belts and heads cleaned.'],
];
const pick = (list) => list[Math.floor(Math.random() * list.length)];
let turn = 0;

export function sell() {
  const [title, category, price, description] = ITEMS[turn % ITEMS.length];
  send('/api/auctions', 'create', {
    seller: NAMES[turn % NAMES.length], title, category, description,
    start_price: price, min_increment: Math.max(100, Math.round(price / 5000) * 100),
    duration_secs: 60 + Math.floor(Math.random() * 540),
  }, 1);
  turn += 1;
  sleep(turn < ITEMS.length ? 0.2 : 25);
}

export function trade() {
  const open = (http.get(`${BASE}/api/auctions`).json('auctions') || []).filter((a) => a.status === 'open');
  if (open.length) {
    const a = pick(open);
    const bidder = pick(NAMES.filter((n) => n !== a.seller && n !== a.leader));
    const amount = a.min_next_bid + a.min_increment * Math.floor(Math.random() * 3);
    send(`/api/auctions/${a.id}/bids`, 'bid', { bidder, amount }, 1);
  }
  sleep(0.5 + Math.random() * 2);
}
