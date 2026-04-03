# ── Stage 1: build ────────────────────────────────────────────────────────────
FROM golang:1.23-alpine AS builder

WORKDIR /app
COPY go.mod ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o app-teste .

# ── Stage 2: runtime ──────────────────────────────────────────────────────────
FROM alpine:3.20

# openssh-server: para o agente-watcher se conectar via SSH e ler logs
# git: para o agente fazer pull/push
RUN apk add --no-cache openssh-server git

# Gera chaves do host SSH (necessário para o daemon funcionar)
RUN ssh-keygen -A

# Cria diretório SSH com permissões corretas
RUN mkdir -p /root/.ssh && chmod 700 /root/.ssh

# A chave pública é injetada em runtime via entrypoint (não bake na imagem)
# para não vazar credenciais no histórico de layers

COPY --from=builder /app/app-teste /app/app-teste
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

# 8080: HTTP da aplicação
# 22:   SSH para o agente
EXPOSE 8080 22

ENTRYPOINT ["/entrypoint.sh"]
