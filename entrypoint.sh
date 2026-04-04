#!/bin/sh
set -e

# Instala a chave pública do agente em authorized_keys.
# A chave é montada como variável de ambiente para não ficar em layer de imagem.
if [ -n "$SSH_AUTHORIZED_KEY" ]; then
    echo "$SSH_AUTHORIZED_KEY" > /root/.ssh/authorized_keys
    chmod 600 /root/.ssh/authorized_keys
    echo "[entrypoint] chave SSH do agente instalada"
else
    echo "[entrypoint] AVISO: SSH_AUTHORIZED_KEY não definida — SSH do agente não funcionará"
fi

# Configura git para o agente poder fazer commits
git config --global user.email "${GIT_EMAIL:-agente@app-teste.local}"
git config --global user.name "${GIT_NAME:-Agente IA}"
git config --global --add safe.directory /app

# Inicializa repo git se não existir (para o agente poder commitar fixes)
if [ ! -d /app/.git ]; then
    cd /app
    git init
    git add .
    git commit -m "chore: estado inicial do app-teste"
    echo "[entrypoint] repositório git inicializado em /app"
fi

# Inicia o daemon SSH em foreground como processo filho
/usr/sbin/sshd -D &
SSH_PID=$!
echo "[entrypoint] sshd iniciado (PID $SSH_PID)"

# Inicia a aplicação e redireciona saída para /var/log/app.log
# (necessário para o agente-watcher fazer tail via SSH)
echo "[entrypoint] iniciando app-teste..."
/app/app-teste 2>&1 | tee /var/log/app.log
