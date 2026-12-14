#!/bin/sh
set -eu

SSH_DIR="/home/spark/.ssh"

# Preparation des repertoires
mkdir -p /run/sshd "$SSH_DIR"
# Windows bind mounts can appear world-readable. Only root needs these sources.
chmod 700 /run/secrets
chmod 700 "$SSH_DIR"

# Verification des fichiers SSH
for file in \
    airflow_spark_public_key \
    ssh_host_ed25519_key \
    ssh_host_ed25519_key.pub
do
    if [ ! -s "/run/secrets/$file" ]; then
        echo "ERROR: Missing SSH file: $file"
        exit 1
    fi
done

# Installation de la cle publique Airflow
cp /run/secrets/airflow_spark_public_key \
    "$SSH_DIR/authorized_keys"

chmod 600 "$SSH_DIR/authorized_keys"

# Restauration de l'identite du serveur SSH
cp /run/secrets/ssh_host_ed25519_key \
    /etc/ssh/ssh_host_ed25519_key

cp /run/secrets/ssh_host_ed25519_key.pub \
    /etc/ssh/ssh_host_ed25519_key.pub

chown root:root /etc/ssh/ssh_host_ed25519_key*
chmod 600 /etc/ssh/ssh_host_ed25519_key
chmod 644 /etc/ssh/ssh_host_ed25519_key.pub

# Transmission des variables aux sessions SSH
umask 077

printenv | grep -E '^(IL14_ENVIRONMENT|IL14_S3_ENDPOINT|IL14_BUCKET|AWS_ACCESS_KEY_ID|AWS_SECRET_ACCESS_KEY|PYSPARK_SUBMIT_ARGS|IL14_GRAFANA_DB_URL|IL14_GRAFANA_DB_USER|IL14_GRAFANA_DB_PASSWORD|IL14_ALLOW_OBSERVED_REFRESH|KAFKA_BOOTSTRAP_SERVERS|IL14_GTFS_URI|IL14_MODEL_VERSION|IL14_STREAM_MODE)=' \
    > "$SSH_DIR/environment"

chmod 600 "$SSH_DIR/environment"
chown -R spark:spark "$SSH_DIR"

# Verification de la configuration SSH
/usr/sbin/sshd -t

echo "IL14 Spark SSH runtime ready"

# Demarrage avec l'identite SSH sauvegardee
exec /usr/sbin/sshd -D -e \
    -h /etc/ssh/ssh_host_ed25519_key