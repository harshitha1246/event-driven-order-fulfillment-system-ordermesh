FROM node:20-alpine

RUN apk add --no-cache curl
WORKDIR /app

COPY notification-service/package*.json ./notification-service/
RUN cd notification-service && npm install --omit=dev

COPY shared ./shared
COPY notification-service ./notification-service

WORKDIR /app/notification-service
EXPOSE 3004
CMD ["npm", "start"]
