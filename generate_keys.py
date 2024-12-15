from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives import serialization

import os
import json

servers = ['S1', 'S2', 'S3', 'S4', 'S5', 'S6', 'S7', 'S8', 'S9', 'S10', 'S11', 'S12']
clients = ['CLIENT']

public_keys = {}

key_dir = "keys"
if not os.path.exists(key_dir):
    os.makedirs(key_dir)

def generate_rsa_key_pair(name):

    private_key = rsa.generate_private_key(
        public_exponent=65537,
        key_size=2048
    )
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.TraditionalOpenSSL,
        encryption_algorithm=serialization.NoEncryption()
    )

    public_key = private_key.public_key()
    public_pem = public_key.public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo
    )

    private_filename = os.path.join(key_dir, f"{name}_private_key.pem")
    public_filename = os.path.join(key_dir, f"{name}_public_key.pem")

    with open(private_filename, "wb") as f:
        f.write(private_pem)
    with open(public_filename, "wb") as f:
        f.write(public_pem)

    return public_pem.decode('utf-8')

for server in servers:
    public_keys[server] = generate_rsa_key_pair(server)

for client in clients:
    public_keys[client] = generate_rsa_key_pair(client)

json_filename = os.path.join(key_dir, f"public_keys.json")
with open(json_filename, "w") as f:
    json.dump(public_keys, f, indent=4)
