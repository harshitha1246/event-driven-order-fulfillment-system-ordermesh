FROM node:20-alpine

RUN apk add --no-cache curl
WORKDIR /app

COPY order-service/package*.json ./order-service/
RUN cd order-service && npm install --omit=dev

COPY shared ./shared
COPY order-service ./order-service

WORKDIR /app/order-service
EXPOSE 3000
CMD ["npm", "start"]
