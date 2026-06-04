class Config:
    # ----- Serviço de Nomes -----
    # ÚNICO endereço de processo permitido na configuração. O Serviço de Nomes
    # acumula a função de Diretório e substitui o antigo GroupMngr.
    # AWS: deixar o IP público da VM do Serviço de Nomes.
    # Local: usar '127.0.0.1'.
    NAMESERVICE_ADDR = '127.0.0.1'
    NAMESERVICE_PORT = 5680

    @classmethod
    def nameservice_url(cls):
        return f"http://{cls.NAMESERVICE_ADDR}:{cls.NAMESERVICE_PORT}"

    # ----- Auto-configuração do peer (não é endereço de outro processo) -----
    # Porta UDP que o PRÓPRIO peer escolhe para escutar mensagens de chat.
    # Em deploy AWS (uma VM por peer) todos podem usar a mesma porta.
    # Em teste local na mesma máquina, sobrescreva via --port no chatPeer.
    PEER_UDP_PORT = 6789

    # Intervalo (s) entre chamadas discover("peer") ao Serviço de Nomes.
    # Permite que peers que entram depois sejam descobertos pelos antigos.
    PEER_LIST_REFRESH_SEC = 5
