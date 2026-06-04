"""
chatPeer — instância da aplicação de chat distribuído.

Cada peer:
  1. Registra-se no Serviço de Nomes: bind(peer_id, "ip:port") + register(peer_id, "peer").
  2. Periodicamente descobre os peers ativos via discover("peer").
  3. Lê mensagens do stdin e propaga via multicast UDP a todos os peers.
  4. Recebe mensagens UDP de outros peers e as imprime.

Mensagens (pickle de dict):
    {
        'type':       'CHAT' | 'JOIN' | 'LEAVE',
        'peer_id':    'username@ip:port',
        'username':   str,
        'lamport':    int,    # relógio lógico de Lamport
        'wall_clock': float,  # time.time() no remetente, só para exibição
        'text':       str     # vazio para JOIN/LEAVE
    }

Comandos do usuário no terminal:
    /quit  — sair (envia LEAVE e desregistra)
    /who   — listar peers conhecidos
    /help  — ajuda
"""

from socket import AF_INET, SOCK_DGRAM, SOL_SOCKET, SO_REUSEADDR, socket
import argparse
import pickle
import threading
import time
import sys
from constMP import Config
from nameClient import NameServiceClient


def _is_local_addr(addr):
    return addr in ("127.0.0.1", "localhost", "::1")


def _resolve_my_ip(nameservice_addr):
    if _is_local_addr(nameservice_addr):
        return "127.0.0.1"
    try:
        import urllib.request
        with urllib.request.urlopen("https://api.ipify.org", timeout=5) as resp:
            return resp.read().decode("utf-8").strip()
    except Exception as exc:
        print(f"[warn] não consegui obter IP público ({exc}); usando 127.0.0.1")
        return "127.0.0.1"


class ChatPeer:
    def __init__(self, name, udp_port, my_ip):
        self.name = name
        self.udp_port = udp_port
        self.my_ip = my_ip
        self.peer_id = f"{name}@{my_ip}:{udp_port}"
        self.address = f"{my_ip}:{udp_port}"

        # Cliente do Serviço de Nomes (substitui o antigo GroupMngr).
        self._ns = NameServiceClient(Config.nameservice_url())

        self._lamport = 0
        self._lamport_lock = threading.Lock()

        # peers[i] = (ip, port, username); só usado pela thread de envio.
        self._peers = []
        self._peers_lock = threading.Lock()

        # (ip, port) dos peers que já receberam JOIN vindo de mim.
        self._announced_to = set()
        self._announced_lock = threading.Lock()

        self._stopping = threading.Event()

        self._send_sock = socket(AF_INET, SOCK_DGRAM)
        self._recv_sock = socket(AF_INET, SOCK_DGRAM)
        self._recv_sock.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
        self._recv_sock.bind(("0.0.0.0", udp_port))

    # ----- relógio de Lamport -----

    def _tick_send(self):
        with self._lamport_lock:
            self._lamport += 1
            return self._lamport

    def _tick_recv(self, remote_lamport):
        with self._lamport_lock:
            self._lamport = max(self._lamport, int(remote_lamport)) + 1
            return self._lamport

    # ----- Serviço de Nomes (REST) -----

    def register(self):
        """Vincula o peer (bind) e marca seu tipo como 'peer' (register)."""
        if self._ns.bind(self.peer_id, self.address):
            self._ns.register(self.peer_id, "peer")

    def unregister(self):
        self._ns.unbind(self.peer_id)

    def fetch_peers(self):
        """discover('peer') no Serviço de Nomes e anuncia JOIN para peers novos."""
        procs = self._ns.discover("peer")
        peers = []
        for proc in procs:
            parsed = self._parse_address(proc.get("address"), proc.get("name"))
            if parsed is not None:
                peers.append(parsed)
        with self._peers_lock:
            self._peers = list(peers)
        self._announce_to_new_peers(peers)

    @staticmethod
    def _parse_address(address, name):
        """Converte ('ip:port', 'username@ip:port') em (ip, port, username)."""
        if not isinstance(address, str) or ":" not in address:
            return None
        try:
            ip, port_str = address.rsplit(":", 1)
            port = int(port_str)
        except ValueError:
            return None
        username = name.split("@", 1)[0] if isinstance(name, str) and "@" in name else (name or "?")
        return ip, port, username

    def _announce_to_new_peers(self, peers):
        new_targets = []
        with self._announced_lock:
            for ip, port, _username in peers:
                if (ip, port) == (self.my_ip, self.udp_port):
                    continue
                key = (ip, port)
                if key not in self._announced_to:
                    self._announced_to.add(key)
                    new_targets.append(key)
        if not new_targets:
            return
        msg = self._make_msg("JOIN")
        payload = pickle.dumps(msg)
        for ip, port in new_targets:
            try:
                self._send_sock.sendto(payload, (ip, port))
            except OSError as exc:
                print(f"[warn] falha enviando JOIN para {ip}:{port}: {exc}")

    # ----- envio multicast -----

    def _send_to_all(self, msg):
        with self._peers_lock:
            targets = list(self._peers)
        payload = pickle.dumps(msg)
        for ip, port, _username in targets:
            if (ip, port) == (self.my_ip, self.udp_port):
                continue
            try:
                self._send_sock.sendto(payload, (ip, port))
            except OSError as exc:
                print(f"[warn] falha enviando para {ip}:{port}: {exc}")

    def _make_msg(self, msg_type, text=""):
        return {
            "type": msg_type,
            "peer_id": self.peer_id,
            "username": self.name,
            "lamport": self._tick_send(),
            "wall_clock": time.time(),
            "text": text,
        }

    def broadcast_chat(self, text):
        # Atualiza a lista antes de enviar para que peers que entraram entre
        # refreshes ainda recebam a mensagem.
        try:
            self.fetch_peers()
        except Exception as exc:
            print(f"[warn] refresh pré-chat falhou: {exc}")
        self._send_to_all(self._make_msg("CHAT", text))

    def broadcast_leave(self):
        self._send_to_all(self._make_msg("LEAVE"))

    # ----- threads -----

    def _receiver_loop(self):
        while not self._stopping.is_set():
            try:
                raw, _addr = self._recv_sock.recvfrom(8192)
            except OSError:
                return
            try:
                msg = pickle.loads(raw)
            except (pickle.UnpicklingError, EOFError, ValueError) as exc:
                print(f"[warn] mensagem inválida descartada: {exc}")
                continue
            if not isinstance(msg, dict) or msg.get("peer_id") == self.peer_id:
                continue
            self._learn_peer_from_msg(msg)
            lc = self._tick_recv(msg.get("lamport", 0))
            self._render(msg, lc)

    def _learn_peer_from_msg(self, msg):
        """Adiciona ao peer list local um peer recém-visto (otimização para
        cortar a latência do refresh do GroupMngr)."""
        parsed = self._parse_peer_id(msg.get("peer_id"))
        if parsed is None:
            return
        ip, port, username = parsed
        if (ip, port) == (self.my_ip, self.udp_port):
            return
        with self._peers_lock:
            for entry in self._peers:
                if (entry[0], entry[1]) == (ip, port):
                    return
            self._peers.append((ip, port, username))

    @staticmethod
    def _parse_peer_id(peer_id):
        if not isinstance(peer_id, str) or "@" not in peer_id:
            return None
        try:
            username, addr = peer_id.split("@", 1)
            ip, port_str = addr.rsplit(":", 1)
            return ip, int(port_str), username
        except ValueError:
            return None

    def _refresher_loop(self):
        while not self._stopping.wait(Config.PEER_LIST_REFRESH_SEC):
            try:
                self.fetch_peers()
            except Exception as exc:
                print(f"[warn] refresh de peers falhou: {exc}")

    def _render(self, msg, local_lamport):
        ts = time.strftime("%H:%M:%S", time.localtime(msg.get("wall_clock", time.time())))
        kind = msg.get("type")
        user = msg.get("username", "?")
        if kind == "CHAT":
            print(f"\r[{ts}] [L={local_lamport}] {user}: {msg.get('text','')}")
        elif kind == "JOIN":
            print(f"\r[{ts}] [L={local_lamport}] *** {user} entrou no chat ***")
        elif kind == "LEAVE":
            print(f"\r[{ts}] [L={local_lamport}] *** {user} saiu do chat ***")
        else:
            print(f"\r[{ts}] [L={local_lamport}] (tipo desconhecido: {kind!r})")
        sys.stdout.write(f"{self.name}> ")
        sys.stdout.flush()

    # ----- main loop -----

    def _print_help(self):
        print("Comandos: /quit | /who | /help — qualquer outra coisa é mensagem.")

    def _print_who(self):
        try:
            self.fetch_peers()
        except Exception as exc:
            print(f"[warn] refresh do /who falhou: {exc}")
        with self._peers_lock:
            peers = list(self._peers)
        print(f"Peers conhecidos ({len(peers)}):")
        for ip, port, username in peers:
            mark = " (eu)" if (ip, port) == (self.my_ip, self.udp_port) else ""
            print(f"  - {username} @ {ip}:{port}{mark}")

    def _main_loop(self):
        self._print_help()
        while True:
            try:
                line = input(f"{self.name}> ")
            except (EOFError, KeyboardInterrupt):
                print()
                return
            line = line.strip()
            if not line:
                continue
            if line == "/quit":
                return
            if line == "/who":
                self._print_who()
                continue
            if line == "/help":
                self._print_help()
                continue
            self.broadcast_chat(line)

    def run(self):
        print(f"[init] {self.peer_id}")
        print(f"[init] Serviço de Nomes em {Config.nameservice_url()}")
        self.register()

        receiver = threading.Thread(target=self._receiver_loop, daemon=True)
        refresher = threading.Thread(target=self._refresher_loop, daemon=True)
        receiver.start()
        refresher.start()

        # Primeiro fetch dispara JOIN automaticamente para todos os peers
        # já presentes no registry.
        self.fetch_peers()
        try:
            self._main_loop()
        finally:
            self._stopping.set()
            self.broadcast_leave()
            self.unregister()
            try:
                self._recv_sock.close()
            except OSError:
                pass
            try:
                self._send_sock.close()
            except OSError:
                pass
            print("[bye]")


def parse_args():
    p = argparse.ArgumentParser(description="Peer interativo de chat distribuído.")
    p.add_argument("--name", required=True, help="Nome de exibição do usuário.")
    p.add_argument("--port", type=int, default=Config.PEER_UDP_PORT,
                   help=f"Porta UDP local (default {Config.PEER_UDP_PORT}). "
                        "Use portas distintas ao rodar peers locais na mesma máquina.")
    p.add_argument("--ip", default=None,
                   help="IP a registrar no Serviço de Nomes. Default: 127.0.0.1 se "
                        "o Serviço de Nomes é local, senão IP público via ipify.org.")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    my_ip = args.ip or _resolve_my_ip(Config.NAMESERVICE_ADDR)
    ChatPeer(name=args.name, udp_port=args.port, my_ip=my_ip).run()
