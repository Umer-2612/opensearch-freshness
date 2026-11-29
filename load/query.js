// Query load for the benchmark: keyword searches against the read alias at a fixed rate.
// The pull-lanes strategy has to collapse two indices, so its query differs on purpose.
import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.OPENSEARCH_URL || 'http://localhost:9200';
const STRATEGY = (__ENV.STRATEGY || 'push-full').toLowerCase().replace('_', '-');
const QPS = parseInt(__ENV.QPS || '30', 10);
const DURATION = __ENV.DURATION || '120s';

const TERMS = [
  'phone case', 'usb cable', 'headphones', 'water bottle', 'notebook', 'led light',
  'charger', 'backpack', 'coffee', 'desk lamp', 'running shoes', 'kitchen knife',
  'dog toy', 'yoga mat', 'screen protector', 'batteries', 'mouse', 'keyboard',
  'socks', 'shampoo', 'frame', 'storage box', 'hdmi', 'blanket', 'mug', 'watch band',
  'pillow', 'toothbrush', 'bluetooth speaker', 'tripod', 'pen', 'sunglasses',
];

export const options = {
  discardResponseBodies: true,
  scenarios: {
    search: {
      executor: 'constant-arrival-rate',
      rate: QPS,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 20,
      maxVUs: 200,
    },
  },
};

function body(term) {
  const q = {
    size: 10,
    query: { multi_match: { query: term, fields: ['title^2', 'bullets', 'description'] } },
    _source: ['product_id', 'title', 'price', 'stock', 'version'],
  };
  if (STRATEGY === 'pull-lanes') {
    q.collapse = {
      field: 'product_id',
      inner_hits: { name: 'latest', size: 1, sort: [{ version: { order: 'desc' } }] },
    };
  }
  return JSON.stringify(q);
}

export default function () {
  const term = TERMS[Math.floor(Math.random() * TERMS.length)];
  const res = http.post(`${BASE}/products_read/_search`, body(term), {
    headers: { 'Content-Type': 'application/json' },
  });
  check(res, { 'status 200': (r) => r.status === 200 });
}
