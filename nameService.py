"""
nameService — Serviço de Nomes (e Diretório) do chat distribuído.

Serviço simples, sem hierarquia e sem replicação. Mantém registros
nome -> {endereço, tipo} em memória e os expõe via HTTP/JSON (REST). Substitui
o antigo GroupMngr: além de resolver nomes, responde consultas por atributo
(tipo) atuando como Serviço de Diretório.

Interface (REST):
    bind(nome, endereço)   PUT    /names/{nome}        body {"address": "ip:port"}
    lookup(nome)           GET    /names/{nome}
    unbind(nome)           DELETE /names/{nome}
    register(nome, tipo)   PUT    /names/{nome}/type   body {"type": "peer"}
    discover(tipo)         GET    /discover?type=peer

Códigos HTTP: 200 ok, 400 entrada inválida, 404 nome inexistente.

Roda em uma VM central (ex.: AWS EC2 com IP público em
constMP.NAMESERVICE_ADDR).
"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs, unquote
import json
import threading
from constMP import Config


class NameNotFound(Exception):
    """Levantada quando uma operação referencia um nome inexistente."""


class InvalidRequest(Exception):
    """Levantada quando faltam campos obrigatórios na requisição."""


class NameService:
    """Lógica pura do serviço (sem HTTP), fácil de testar isoladamente."""

    def __init__(self):
        # nome -> {"address": str, "type": str | None}
        self._records = {}
        self._lock = threading.Lock()

    def bind(self, name, address):
        if not name or not address:
            raise InvalidRequest("nome e endereço são obrigatórios")
        with self._lock:
            # Idempotente: cria ou atualiza, preservando o tipo já registrado.
            rec = self._records.get(name, {"address": None, "type": None})
            rec["address"] = address
            self._records[name] = rec
        print(f"[bind] {name} -> {address}")
        return {"status": "ok", "name": name, "address": address}

    def lookup(self, name):
        with self._lock:
            rec = self._records.get(name)
        if rec is None:
            raise NameNotFound(name)
        print(f"[lookup] {name} -> {rec['address']}")
        return {"name": name, "address": rec["address"], "type": rec["type"]}

    def unbind(self, name):
        with self._lock:
            self._records.pop(name, None)
        print(f"[unbind] {name}")
        return {"status": "ok", "name": name}

    def register(self, name, type_):
        if not type_:
            raise InvalidRequest("tipo é obrigatório")
        with self._lock:
            rec = self._records.get(name)
            if rec is None:
                raise NameNotFound(name)
            rec["type"] = type_
        print(f"[register] {name} : tipo={type_}")
        return {"status": "ok", "name": name, "type": type_}

    def discover(self, type_):
        with self._lock:
            procs = [
                {"name": n, "address": r["address"]}
                for n, r in self._records.items()
                if r["type"] == type_ and r["address"]
            ]
        print(f"[discover] tipo={type_} -> {len(procs)} processo(s)")
        return {"type": type_, "processes": procs}


class _Handler(BaseHTTPRequestHandler):
    service = None  # injetado em run()

    # ----- helpers -----

    def _send_json(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self):
        length = int(self.headers.get("Content-Length", 0) or 0)
        if length == 0:
            return {}
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
            return data if isinstance(data, dict) else {}
        except (json.JSONDecodeError, UnicodeDecodeError):
            return {}

    @staticmethod
    def _path_parts(path):
        parsed = urlparse(path)
        parts = [unquote(p) for p in parsed.path.strip("/").split("/") if p]
        query = parse_qs(parsed.query)
        return parts, query

    def _dispatch(self, method):
        parts, query = self._path_parts(self.path)
        body = self._read_json_body() if method in ("PUT", "POST") else {}
        try:
            # /discover?type=peer
            if method == "GET" and parts == ["discover"]:
                type_ = (query.get("type") or [""])[0]
                return self._send_json(200, self.service.discover(type_))

            # /names/{nome}/type  -> register
            if method == "PUT" and len(parts) == 3 and parts[0] == "names" \
                    and parts[2] == "type":
                result = self.service.register(parts[1], body.get("type"))
                return self._send_json(200, result)

            # /names/{nome}  -> bind / lookup / unbind
            if len(parts) == 2 and parts[0] == "names":
                name = parts[1]
                if method == "PUT":
                    return self._send_json(200, self.service.bind(name, body.get("address")))
                if method == "GET":
                    return self._send_json(200, self.service.lookup(name))
                if method == "DELETE":
                    return self._send_json(200, self.service.unbind(name))

            return self._send_json(404, {"status": "error", "error": "rota não encontrada"})
        except NameNotFound as exc:
            return self._send_json(404, {"status": "error", "error": f"nome não existe: {exc}"})
        except InvalidRequest as exc:
            return self._send_json(400, {"status": "error", "error": str(exc)})

    # ----- verbos HTTP -----

    def do_GET(self):
        self._dispatch("GET")

    def do_PUT(self):
        self._dispatch("PUT")

    def do_DELETE(self):
        self._dispatch("DELETE")

    def log_message(self, *args):
        # Silencia o log padrão do http.server; usamos prints próprios.
        pass


def run(port=Config.NAMESERVICE_PORT):
    _Handler.service = NameService()
    server = ThreadingHTTPServer(("0.0.0.0", port), _Handler)
    print(f"Serviço de Nomes ouvindo em HTTP na porta {port}…")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nServiço de Nomes encerrado.")
    finally:
        server.server_close()


if __name__ == "__main__":
    run()
