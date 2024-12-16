import grpc
from concurrent import futures
import twopcbyz_pb2
import twopcbyz_pb2_grpc
from google.protobuf.timestamp_pb2 import Timestamp
from google.protobuf import empty_pb2 as empty

import sys
import time
import datetime
import json

from crypto import *

# Networking and cluster variables
client_port = sys.argv[1]
client_name = 'CLIENT'

server_to_port = {'S1': 50051, 'S2': 50052, 'S3': 50053, 'S4': 50054, 'S5': 50055, 'S6': 50056, 'S7': 50057, 'S8': 50058, 'S9': 50059, 'S10': 50060, 'S11': 50061, 'S12': 50062}
c1_to_port = {'S1': 50051, 'S2': 50052, 'S3': 50053, 'S4': 50054}
c2_to_port = {'S5': 50055, 'S6': 50056, 'S7': 50057, 'S8': 50058}
c3_to_port = {'S9': 50059, 'S10': 50060, 'S11': 50061, 'S12': 50062}

c1 = set(list(range(1, 1001)))
c2 = set(list(range(1001, 2001)))
c3 = set(list(range(2001, 3001)))

# Crypto variables
private_key, public_keys = load_keys(client_name)

# Performance tracking variables (not required)
# total_processing_time = 0.0
# total_requests = 0

class TwopcbyzServicer(twopcbyz_pb2_grpc.TwopcbyzServicer):

    c1_contact = 'S1'
    c2_contact = 'S5'
    c3_contact = 'S9'

    def SendContact(self, request, context):
        # print(f'Received ({request.c1}, {request.c2}, {request.c3}) from controller')
        self.c1_contact = request.c1
        self.c2_contact = request.c2
        self.c3_contact = request.c3
        print(f'Contact servers: ({self.c1_contact}, {self.c2_contact}, {self.c3_contact})')
        return empty.Empty()

    def SendTransaction(self, request, context):
        print(f'Received ({request.sender}, {request.receiver}, {request.amount}) from controller')
        sender = request.sender
        if sender in c1:
            contact = self.c1_contact
            print(f'Forwarding request to contact server {contact} for cluster C1')
        elif sender in c2:
            contact = self.c2_contact
            print(f'Forwarding request to contact server {contact} for cluster C2')
        else:
            contact = self.c3_contact
            print(f'Forwarding request to contact server {contact} for cluster C3')

        # global total_processing_time
        # global total_requests

        # start_time = time.time()
        with grpc.insecure_channel('localhost:' + str(server_to_port[contact])) as channel:
            stub = twopcbyz_pb2_grpc.TwopcbyzStub(channel)
            try:
                now = datetime.datetime.now()
                timestamp = Timestamp()
                timestamp.FromDatetime(now)

                message = json.dumps( (client_name, timestamp, request), default=str)
                signature = sign(message, private_key)

                response = stub.SendClientRequest(twopcbyz_pb2.ClientRequest(client=client_name, timestamp=timestamp, transaction=request, signature=signature))
                # print(f'Received from server: {response.message}')
            except grpc.RpcError as e:
                if e.code() != grpc.StatusCode.CANCELLED:
                    print(f"RPC Error: {e.code()}, {e.details()}")
                # pass
        # end_time = time.time()
        # total_processing_time += end_time - start_time
        # total_requests += 1

        return empty.Empty()

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    twopcbyz_pb2_grpc.add_TwopcbyzServicer_to_server(TwopcbyzServicer(), server)
    server.add_insecure_port('[::]:' + client_port)
    server.start()

    while True:
        print('1) PrintBalance')
        print('2) PrintDatastore')
        # print('3) Performance')
        print('4) Exit')

        user_input = input('Enter a number option: ')
        if user_input == '1':
            user_input = input('Enter a client ID: ')
            try:
                data_item = int(user_input)
            except ValueError:
                print("Please enter an integer")
                continue
            if data_item in c1:
                cluster = c1_to_port
            elif data_item in c2:
                cluster = c2_to_port
            elif data_item in c3:
                cluster = c3_to_port
            else:
                print("Client ID not found in clusters")
                continue
            for server, port in cluster.items():
                with grpc.insecure_channel('localhost:' + str(port)) as channel:
                    stub = twopcbyz_pb2_grpc.TwopcbyzStub(channel)
                    try:
                        stub.PrintBalance(twopcbyz_pb2.BalanceRequest(data_item=data_item))
                    except grpc.RpcError as e:
                        print(f"RPC Error: {e.code()}, {e.details()}")

        elif user_input == '2':
            for server, port in server_to_port.items():
                with grpc.insecure_channel('localhost:' + str(port)) as channel:
                    stub = twopcbyz_pb2_grpc.TwopcbyzStub(channel)
                    try:
                        stub.PrintDatastore(empty.Empty())
                    except grpc.RpcError as e:
                        print(f"RPC Error: {e.code()}, {e.details()}")

        # elif user_input == '3':
        #     if not total_processing_time or not total_requests:
        #         print("Please run a transaction set on the controller in order to gather metrics")
        #     else:
        #         latency = total_processing_time / total_requests
        #         throughput = 1 / latency
        #         print(f'Throughput: {throughput} requests/s, Average latency: {latency}s')

        elif user_input == '4':
            break
        print()


if __name__ == '__main__':
    print(f'{client_name} is live')
    serve()