FROM node:20-alpine

RUN apk add --no-cache curl
WORKDIR /app

COPY payment-service/package*.json ./payment-service/
RUN cd payment-service && npm install --omit=dev

COPY shared ./shared
COPY payment-service ./payment-service

WORKDIR /app/payment-service
EXPOSE 3001
CMD ["npm", "start"]
