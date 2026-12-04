// `ng serve` forwards /dlq to the backend. If the backend runs on another port
// (e.g. SERVER_PORT=8090 ./mvnw spring-boot:run), start with
// BACKEND_URL=http://localhost:8090 npx ng serve
const target = process.env.BACKEND_URL || 'http://localhost:8080';

export default {
  '/dlq': {
    target,
    secure: false,
    changeOrigin: true,
  },
};
