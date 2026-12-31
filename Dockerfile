FROM node:26-alpine

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --ignore-scripts

COPY tsconfig.json tsdown.config.ts ./
COPY src ./src

RUN npm run typecheck && npm run build

CMD ["sleep", "infinity"]
