FROM node:22-alpine
WORKDIR /tool

COPY package.json package-lock.json ./
RUN npm ci --omit=dev

COPY topics.js create-topics.js ./

ENTRYPOINT ["node", "create-topics.js"]
