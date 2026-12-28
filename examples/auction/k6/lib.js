import http from 'k6/http';

export const BASE = __ENV.BASE_URL || 'http://localhost:20490';

const hex = (n) => Array.from({ length: n }, () => Math.floor(Math.random() * 16).toString(16)).join('');

/** Posts JSON; `sample` is the share of requests that are traced through the cluster. */
export function send(path, name, body, sample) {
  const headers = { 'Content-Type': 'application/json' };
  // The gateway traces what it is not told to leave out.
  if (Math.random() >= sample) headers.traceparent = `00-${hex(32)}-${hex(16)}-00`;
  return http.post(`${BASE}${path}`, JSON.stringify(body), {
    headers,
    tags: { name },
    // Losing a race for an auction (409) is a valid answer.
    responseCallback: http.expectedStatuses(200, 201, 409),
  });
}
