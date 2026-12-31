FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends openssh-server sudo iptables iproute2 iputils-ping procps psmisc netcat-openbsd curl && mkdir -p /run/sshd /root/.ssh && rm -rf /var/lib/apt/lists/*
COPY chave.pub /root/.ssh/authorized_keys
RUN chmod 700 /root/.ssh && chmod 600 /root/.ssh/authorized_keys
CMD ["/usr/sbin/sshd", "-D"]
