export default {
  // host: true listens on the LAN too, so a phone on the same Wi-Fi can open http://<this PC's IP>:5173
  server: { host: true, port: 5173, proxy: { '/api': 'http://127.0.0.1:8000' } },
};
