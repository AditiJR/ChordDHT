# main.py
import argparse
import threading
import socketserver
import http.server
import time
import sys

# Import your modular components
from config import ID_SPACE
from data_structures import NodeInfo
from chord import ChordNode
from network import NodeRequestHandler


class NodeHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    """
    A threaded HTTP server that holds a reference to the ChordNode.
    This allows the RequestHandler to access 'self.server.node'.
    """

    def __init__(self, server_address, RequestHandlerClass, node: ChordNode):
        super().__init__(server_address, RequestHandlerClass)
        self.node = node


def main():
    parser = argparse.ArgumentParser(description="Chord DHT Node")
    parser.add_argument("--id", type=int, required=True, help=f"Node ID (0-{ID_SPACE - 1})")
    parser.add_argument("--port", type=int, required=True, help="Port to listen on")
    parser.add_argument("--bootstrap", type=str, default="", help="Bootstrap node (host:port) to join")
    args = parser.parse_args()

    # 1. Initialize Identity
    # In a real deployment, use socket.gethostbyname(socket.gethostname()) instead of localhost
    my_info = NodeInfo(node_id=args.id, host="localhost", port=args.port)

    print(f"[*] Initializing Node {my_info.node_id} on port {my_info.port}...")

    # 2. Initialize Controller (The Brain)
    node = ChordNode(my_info)

    # 3. Handle Bootstrap / Join
    if args.bootstrap:
        try:
            b_host, b_port = args.bootstrap.split(":")
            print(f"[*] Attempting to join ring via bootstrap {b_host}:{b_port}...")
            node.join(b_host, int(b_port))
        except ValueError:
            print("[!] Invalid bootstrap format. Use host:port")
            sys.exit(1)
    else:
        print("[*] Starting as specific Bootstrap Node (Creating new ring)")

    # 4. Start HTTP Server (The Interface)
    # We pass 'node' so the handler can call node.put(), node.get(), etc.
    server = NodeHTTPServer(("localhost", args.port), NodeRequestHandler, node)

    # Start the server in a thread so main() can catch interrupts
    server_thread = threading.Thread(target=server.serve_forever)
    server_thread.daemon = True
    server_thread.start()

    print(f"[*] Node {args.id} is active and listening.")

    # 5. Keep Alive & Graceful Shutdown
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[!] Shutting down...")
        node.leave()
        server.shutdown()
        server.server_close()
        print("[*] Byte.")


if __name__ == "__main__":
    main()