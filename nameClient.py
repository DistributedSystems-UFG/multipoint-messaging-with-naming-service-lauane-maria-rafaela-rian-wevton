"""
nameClient — cliente REST do Serviço de Nomes.

Encapsula as 5 operações (bind, lookup, unbind, register, discover) sobre
HTTP/JSON usando apenas a biblioteca padrão (urllib). É tolerante a falhas:
erros de rede ou respostas de erro retornam None/lista vazia, de modo que o
peer continue funcionando mesmo se uma chamada falhar.
"""

from urllib.parse import quote, urlencode
import urllib.request
import urllib.error
import json


class NameServiceClient:
    def __init__(self, base_url, timeout=5):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    # ----- transporte -----

    def _request(self, method, path, body=None):
        url = f"{self.base_url}{path}"
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        if data is not None:
            req.add_header("Content-Type", "application/json")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            raw = resp.read()
        return json.loads(raw.decode("utf-8")) if raw else {}

    # ----- operações da interface -----

    def bind(self, name, address):
        """Cria/atualiza nome->endereço. Retorna True (ok) ou False (erro)."""
        try:
            self._request("PUT", f"/names/{quote(name, safe='')}",
                          {"address": address})
            return True
        except (urllib.error.URLError, OSError, ValueError) as exc:
            print(f"[warn] bind falhou: {exc}")
            return False

    def lookup(self, name):
        """Retorna o endereço associado ao nome, ou None se não existir."""
        try:
            resp = self._request("GET", f"/names/{quote(name, safe='')}")
            return resp.get("address")
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            print(f"[warn] lookup falhou: {exc}")
            return None
        except (urllib.error.URLError, OSError, ValueError) as exc:
            print(f"[warn] lookup falhou: {exc}")
            return None

    def unbind(self, name):
        """Remove um nome. Retorna True em caso de sucesso."""
        try:
            self._request("DELETE", f"/names/{quote(name, safe='')}")
            return True
        except (urllib.error.URLError, OSError, ValueError) as exc:
            print(f"[warn] unbind falhou: {exc}")
            return False

    def register(self, name, type_):
        """Associa um tipo a um nome já vinculado. True (ok) / False (erro)."""
        try:
            self._request("PUT", f"/names/{quote(name, safe='')}/type",
                          {"type": type_})
            return True
        except urllib.error.HTTPError as exc:
            print(f"[warn] register falhou (nome inexistente?): {exc}")
            return False
        except (urllib.error.URLError, OSError, ValueError) as exc:
            print(f"[warn] register falhou: {exc}")
            return False

    def discover(self, type_):
        """Retorna lista de dicts {'name', 'address'} dos processos do tipo."""
        try:
            query = urlencode({"type": type_})
            resp = self._request("GET", f"/discover?{query}")
            return resp.get("processes", [])
        except (urllib.error.URLError, OSError, ValueError) as exc:
            print(f"[warn] discover falhou: {exc}")
            return []
