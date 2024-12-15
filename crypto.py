from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding

import os
import json

key_dir = "keys"
public_key_file = os.path.join(key_dir, "public_keys.json")

def load_keys(name):
    private_filename = os.path.join(key_dir, f"{name}_private_key.pem")

    with open(private_filename, 'rb') as f:
        private_key = serialization.load_pem_private_key(
            f.read(),
            password=None
        )

    with open(public_key_file, 'r') as f:
        data = json.load(f)
        public_keys = {}

        for name, public_pem in data.items():
            public_keys[name] = serialization.load_pem_public_key(
                public_pem.encode()
            )

    return (private_key, public_keys)

# Assume private key is already loaded by client/server
def sign(message, private_key):
    signature = private_key.sign(
        message.encode(),
        padding.PKCS1v15(),
        hashes.SHA256()
    )
    return signature

# Assume private key is already loaded by client/server
def verify(message, signature, public_key):
    try:
        public_key.verify(
            signature,
            message.encode(),
            padding.PKCS1v15(),
            hashes.SHA256()
        )
        # print("Signature is valid")
        return True

    except Exception as e:
        # print(f"Signature verification failed: {e}")
        return False
    