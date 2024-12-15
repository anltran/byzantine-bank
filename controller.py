import grpc
import twopcbyz_pb2
import twopcbyz_pb2_grpc
from google.protobuf import empty_pb2 as empty

import csv
import subprocess
import re
import time

# { set number : ( [live servers], [contact servers], [byzantine servers] [transactions] ) }
test_cases = {}

server_to_port = {'S1': 50051, 'S2': 50052, 'S3': 50053, 'S4': 50054, 'S5': 50055, 'S6': 50056, 'S7': 50057, 'S8': 50058, 'S9': 50059, 'S10': 50060, 'S11': 50061, 'S12': 50062}
c1_to_port = {'S1': 50051, 'S2': 50052, 'S3': 50053, 'S4': 50054}
c2_to_port = {'S5': 50055, 'S6': 50056, 'S7': 50057, 'S8': 50058}
c3_to_port = {'S9': 50059, 'S10': 50060, 'S11': 50061, 'S12': 50062}

client_port = 50063

# subprocess.run(['python', 'init_mongodb.py'])

with open('Lab4_Testset_1.csv', 'r') as file:
    csvFile = csv.reader(file)

    current_set = 0
    for line in csvFile:
        if line[0]:
            current_set = line[0]
            test_cases[current_set] = (line[2], line[3], line[4], [])
        test_cases[current_set][3].append(line[1])

# print(test_cases)

def launch_script(script_path, *args):
    subprocess.Popen(["python", script_path] + list(args), creationflags=subprocess.CREATE_NEW_CONSOLE)

for server, port in server_to_port.items():
    launch_script("server.py", str(port), server)

# time.sleep(1)
# launch_script("client.py", str(client_port))

current_set = 1
while True:
    if current_set <= len(test_cases):
        print(f'1) Start set number {current_set}')
    print(f'2) Exit')

    user_input = input('Enter a number option: ')
    if user_input == '1' and current_set <= len(test_cases):
        live_servers, contact_servers, byzantine_servers, transactions = test_cases[str(current_set)]
        print(f'Live servers for set {current_set}:', live_servers)
        print(f'Contact servers for set {current_set}:', contact_servers)
        print(f'Byzantine servers for set {current_set}:', byzantine_servers)

        online = [x in live_servers for x in server_to_port.keys()]
        byzantine = [x in byzantine_servers for x in server_to_port.keys()]

        i=0
        for server, port in server_to_port.items():
            with grpc.insecure_channel('localhost:' + str(port)) as channel:
                stub = twopcbyz_pb2_grpc.TwopcbyzStub(channel)
                try:
                    stub.ToggleServerOnline(twopcbyz_pb2.ToggleRequest(toggle=online[i]))
                    stub.ToggleServerByzantine(twopcbyz_pb2.ToggleRequest(toggle=byzantine[i]))
                except grpc.RpcError as e:
                    print(f"RPC Error: {e.code()}, {e.details()}")
                    # pass
            i+=1

        # contact_servers = re.sub(r'[\[\]\s]', '', contact_servers).split(',')
        # with grpc.insecure_channel('localhost:' + str(client_port)) as channel:
        #     stub = twopc_pb2_grpc.TwopcStub(channel)
        #     try:
        #         stub.SendContact(twopc_pb2.ContactRequest(c1=contact_servers[0], c2=contact_servers[1], c3=contact_servers[2]))
        #     except grpc.RpcError as e:
        #         print(f"RPC Error: {e.code()}, {e.details()}")
        #         # pass

        # for server, port in server_to_port.items():
        #     with grpc.insecure_channel('localhost:' + str(port)) as channel:
        #         stub = twopc_pb2_grpc.TwopcStub(channel)
        #         try:
        #             stub.SyncCheck(empty.Empty())
        #         except grpc.RpcError as e:
        #             print(f"RPC Error: {e.code()}, {e.details()}")
        #             # pass

        # for transaction in transactions:
        #     print(f'Sending {transaction}')
        #     transaction = re.sub(r'[\(\)\s]', '', transaction).split(',')
        #     sender, receiver, amount = transaction
        #     with grpc.insecure_channel('localhost:' + str(client_port)) as channel:
        #         stub = twopc_pb2_grpc.TwopcStub(channel)
        #         try:
        #             response = stub.SendTransaction(twopc_pb2.TransactionRequest(sender=int(sender), receiver=int(receiver), amount=int(amount)))
        #             # print(f'Received from {sender}: {response.message}')
        #         except grpc.RpcError as e:
        #             print(f"RPC Error: {e.code()}, {e.details()}")
        #             # pass

        current_set += 1
    elif user_input == '2':
        break