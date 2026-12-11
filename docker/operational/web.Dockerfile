FROM node:22-alpine
WORKDIR /app
COPY chessism_web/package.json chessism_web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY chessism_web/ ./
ENV VITE_API_BASE_URL=/api
RUN npm run build
EXPOSE 6789
CMD ["npm", "run", "dev"]
