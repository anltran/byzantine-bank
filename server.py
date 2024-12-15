import grpc
from concurrent import futures
import twopcbyz_pb2
import twopcbyz_pb2_grpc
from google.protobuf import empty_pb2 as empty

import sys
from collections import defaultdict

from crypto import *
from hashlib import sha256

# Network and cluster variables
port = sys.argv[1]
server_name = sys.argv[2]

c1 = set(['S1', 'S2', 'S3', 'S4'])
c2 = set(['S5', 'S6', 'S7', 'S8'])
c3 = set(['S9', 'S10', 'S11', 'S12'])

if server_name in c1:
    cluster_to_port = {'S1': 50051, 'S2': 50052, 'S3': 50053, 'S4': 50054}
    lock_table = {i: False for i in range(1, 1001)}
elif server_name in c2:
    cluster_to_port = {'S5': 50055, 'S6': 50056, 'S7': 50057, 'S8': 50058}
    lock_table = {i: False for i in range(1001, 2001)}
else:
    cluster_to_port = {'S9': 50059, 'S10': 50060, 'S11': 50061, 'S12': 50062}
    lock_table = {i: False for i in range(2001, 3001)}

# Crypto variables
private_key, public_keys = load_keys(server_name)

# Database init
from pymongo import MongoClient
client = MongoClient('localhost', 27017)
db = client['twopcbyz']
collection = db[server_name]

# Output/2pc variables

# [ ( (sequence_number, leader), P/C/A/'', transaction ) ]
datastore = []
# { sequence_number : (data item, old value, new value) }
wal = {}

# { sequence_number : status_code }
# status_log = {}

# { (view_number, sequence_number) : PreprepareMessage }
# preprepare_log = {}

# { (view_number, sequence_number) : list of PrepareMessages }
# prepare_log = defaultdict(list)

# { (view_number, sequence_number) : list of CommitMessages }
# commit_log = defaultdict(list)

# { sequence_number : result }
# execute_log = {}

# { sequence_number : (view_number, m) }
# execute_queue = {}

class TwopcbyzServicer(twopcbyz_pb2_grpc.TwopcbyzServicer):
    online = True
    byzantine = False

    # PBFT Variables
    view_number = 1 # Should not change due to guaranteed stable leader/no view-change
    sequence_number = 1

    def ToggleServerOnline(self, request, context):
        self.online = request.toggle
        print(f'Server online status: {self.online}')
        return empty.Empty()
    
    def ToggleServerByzantine(self, request, context):
        self.byzantine = request.toggle
        print(f'Server Byzantine status: {self.byzantine}')
        return empty.Empty()
    
    # BUG: Running PrintBalance breaks code for some reason, have to restart for every test case
    def PrintBalance(self, request, context):
        data_item = collection.find_one({"_id": request.data_item})
        if not data_item:
            print("Invalid data item ID in PrintBalance()")
            context.cancel()
            return
        print(data_item)
        return empty.Empty()

    def PrintDatastore(self, request, context):
        print(datastore)
        return empty.Empty()

    def SendClientRequest(self, request, context):
        if not self.online:
            # print(f"Ignoring RPC from {request.sender} because service is offline")
            context.cancel()
            return
        
        print(request)
        return twopcbyz_pb2.ServerMessage(message='OK')

    #     # Section I. Pre-prepare

    #     message = json.dumps( (request.client, request.timestamp, request.transaction), default=str)
    #     if verify(message, request.signature, public_keys[request.client]):
    #         h = sha256()
    #         h.update(message.encode())
    #         message_digest = h.digest()
    #         signature = json.dumps( (self.view_number, self.sequence_number, message_digest), default=str)
    #         signature = sign(signature, private_key)
    #         temp = pbft_pb2.PreprepareMessage(view_number=self.view_number,
    #                                             sequence_number=self.sequence_number,
    #                                             message_digest=message_digest,
    #                                             signature=signature,
    #                                             m=request,
    #                                             server=server_name,
    #                                         )
    #         # WARN TODO: Doesn't specify leader should log its own pre-prepare, but might be necessary for linear PBFT
    #         preprepare_log[(self.view_number, self.sequence_number)] = temp
    #         status_log[self.sequence_number] = 'PP'

    #         responses = []
    #         for server, port in server_to_port.items():
    #             if server == server_name:
    #                 continue
    #             with grpc.insecure_channel('localhost:' + str(port)) as channel:
    #                 stub = pbft_pb2_grpc.PBFTStub(channel)
    #                 try:
    #                     # response is a prepare message
    #                     responses.append(stub.SendPreprepare(temp))
    #                     # print(f'Received from server: {response}')
    #                 except grpc.RpcError as e:
    #                     # print(f"RPC Error: {e.code()}, {e.details()}")
    #                     pass

    #         quorum = 0
    #         for response in responses:
    #             if (response.view_number, response.sequence_number) not in preprepare_log:
    #                 print("No matching pre-prepare message while verifying prepare message")
    #                 continue

    #             preprepare = preprepare_log[(response.view_number, response.sequence_number)]
    #             signature = json.dumps( (response.view_number, response.sequence_number, response.message_digest, response.server), default=str)
    #             if (verify(signature, response.signature, public_keys[response.server]) and
    #                 response.view_number == self.view_number and
    #                 self.low < response.sequence_number < self.high and
    #                 preprepare.view_number == response.view_number and
    #                 preprepare.sequence_number == response.sequence_number and
    #                 preprepare.message_digest == response.message_digest):

    #                 prepare_log[(response.view_number, response.sequence_number)].append(response)
    #                 quorum += 1
    #             else:
    #                 print("Invalid prepare message")

    #         # If quorum is achieved, send out prepare messages
    #         # Technically should send signatures as certificate, but verifying that is too much work
    #         # Section II. Prepare
    #         if quorum >= 4:
    #             status_log[self.sequence_number] = 'P'
    #             signature = json.dumps( (preprepare.view_number, preprepare.sequence_number, preprepare.message_digest, server_name), default=str)
    #             signature = sign(signature, private_key)
    #             temp = pbft_pb2.PrepareMessage(view_number=preprepare.view_number,
    #                                             sequence_number=preprepare.sequence_number,
    #                                             message_digest=preprepare.message_digest,
    #                                             server=server_name,
    #                                             signature=signature)
                
    #             responses = []
    #             for server, port in server_to_port.items():
    #                 if server == server_name:
    #                     continue
    #                 with grpc.insecure_channel('localhost:' + str(port)) as channel:
    #                     stub = pbft_pb2_grpc.PBFTStub(channel)
    #                     try:
    #                         # response is a commit message
    #                         responses.append(stub.SendPrepare(temp))
    #                         # print(f'Received from server commit: {response}')
    #                     except grpc.RpcError as e:
    #                         # print(f"RPC Error: {e.code()}, {e.details()}")
    #                         pass
                
    #             quorum = 0
    #             for response in responses:
    #                 if (response.view_number, response.sequence_number) not in preprepare_log:
    #                     print("No matching pre-prepare message while verifying commit message")
    #                     continue

    #                 preprepare = preprepare_log[(response.view_number, response.sequence_number)]
    #                 signature = json.dumps( (response.view_number, response.sequence_number, response.message_digest, response.server), default=str)
    #                 if (verify(signature, response.signature, public_keys[response.server]) and
    #                     response.view_number == self.view_number and
    #                     self.low < response.sequence_number < self.high and
    #                     preprepare.view_number == response.view_number and
    #                     preprepare.sequence_number == response.sequence_number and
    #                     preprepare.message_digest == response.message_digest):

    #                     commit_log[(response.view_number, response.sequence_number)].append(response)
    #                     quorum += 1
    #                 else:
    #                     print("Invalid commit message")

    #             if quorum >= 4:
    #                 status_log[self.sequence_number] = 'C'
    #                 self.execute(response.view_number, response.sequence_number, preprepare.m)
    #                 signature = json.dumps( (preprepare.view_number, preprepare.sequence_number, preprepare.message_digest, server_name), default=str)
    #                 signature = sign(signature, private_key)
    #                 temp = pbft_pb2.CommitMessage(view_number=preprepare.view_number,
    #                                             sequence_number=preprepare.sequence_number,
    #                                             message_digest=preprepare.message_digest,
    #                                             server=server_name,
    #                                             signature=signature)
    #                 for server, port in server_to_port.items():
    #                     if server == server_name:
    #                         continue
    #                     with grpc.insecure_channel('localhost:' + str(port)) as channel:
    #                         stub = pbft_pb2_grpc.PBFTStub(channel)
    #                         try:
    #                             # response is empty
    #                             response = stub.SendCommit(temp)
    #                         except grpc.RpcError as e:
    #                             # print(f"RPC Error: {e.code()}, {e.details()}")
    #                             pass
    #             else:
    #                 print("Failed to reach quorum with commit messages")
    #         else:
    #             print("Failed to reach quorum with prepare messages")

    #         self.sequence_number += 1
    #         return pbft_pb2.ServerMessage(message='Ok')
    #     else:
    #         return pbft_pb2.ServerMessage(message='Failed to verify signature')
    
    # def SendPreprepare(self, request, context):
    #     if not self.online:
    #         # print(f"Ignoring RPC from {request.server} because service is offline")
    #         context.cancel()
    #         return
        
    #     signature = json.dumps( (request.view_number, request.sequence_number, request.message_digest), default=str)
        
    #     m = request.m
    #     m_digest = json.dumps( (m.client, m.timestamp, m.transaction), default=str)
    #     h = sha256()
    #     h.update(m_digest.encode())
    #     m_digest = h.digest()

    #     if (verify(signature, request.signature, public_keys[request.server]) and 
    #         m_digest == request.message_digest and
    #         (request.view_number, request.sequence_number) not in preprepare_log and
    #         self.low < request.sequence_number < self.high):

    #         status_log[request.sequence_number] = 'PP'
    #         if self.byzantine:
    #             # print(f"Ignoring RPC from {request.server} because I am Byzantine and don't send prepare messages")
    #             context.cancel()
    #             return
    #         preprepare_log[(request.view_number, request.sequence_number)] = request

    #         signature = json.dumps( (request.view_number, request.sequence_number, request.message_digest, server_name), default=str)
    #         signature = sign(signature, private_key)
    #         return pbft_pb2.PrepareMessage(view_number=request.view_number,
    #                                             sequence_number=request.sequence_number,
    #                                             message_digest=request.message_digest,
    #                                             server=server_name,
    #                                             signature=signature
    #                                         )
        
    #     print("Denying pre-prepare message")
    #     context.cancel()
    #     return

    # def SendPrepare(self, request, context):
    #     if not self.online:
    #         # print(f"Ignoring RPC from {request.server} because service is offline")
    #         context.cancel()
    #         return

    #     # Section III. Commit

    #     if (request.view_number, request.sequence_number) not in preprepare_log:
    #         print("No matching pre-prepare message")
    #         context.cancel()
    #         return

    #     preprepare = preprepare_log[(request.view_number, request.sequence_number)]
    #     signature = json.dumps( (request.view_number, request.sequence_number, request.message_digest, request.server), default=str)
    #     if (verify(signature, request.signature, public_keys[request.server]) and
    #         request.view_number == self.view_number and
    #         self.low < request.sequence_number < self.high and
    #         preprepare.view_number == request.view_number and
    #         preprepare.sequence_number == request.sequence_number and
    #         preprepare.message_digest == request.message_digest):

    #         status_log[request.sequence_number] = 'P'
    #         prepare_log[(request.view_number, request.sequence_number)].append(request)
            
    #         signature = json.dumps( (preprepare.view_number, preprepare.sequence_number, preprepare.message_digest, server_name), default=str)
    #         signature = sign(signature, private_key)
    #         return pbft_pb2.CommitMessage(view_number=preprepare.view_number,
    #                                         sequence_number=preprepare.sequence_number,
    #                                         message_digest=preprepare.message_digest,
    #                                         server=server_name,
    #                                         signature=signature)
        
    #     print("Invalid prepare message")
    #     context.cancel()
    #     return
    
    # def SendCommit(self, request, context):
    #     if not self.online:
    #         # print(f"Ignoring RPC from {request.server} because service is offline")
    #         context.cancel()
    #         return

    #     if (request.view_number, request.sequence_number) not in preprepare_log:
    #         print("No matching pre-prepare message")
    #         context.cancel()
    #         return
        
    #     preprepare = preprepare_log[(request.view_number, request.sequence_number)]
    #     signature = json.dumps( (request.view_number, request.sequence_number, request.message_digest, request.server), default=str)
    #     if (verify(signature, request.signature, public_keys[request.server]) and
    #         request.view_number == self.view_number and
    #         self.low < request.sequence_number < self.high and
    #         preprepare.view_number == request.view_number and
    #         preprepare.sequence_number == request.sequence_number and
    #         preprepare.message_digest == request.message_digest):

    #         status_log[request.sequence_number] = 'C'
    #         commit_log[(request.view_number, request.sequence_number)].append(request)
    #         self.execute(request.view_number, request.sequence_number, preprepare.m)
    #         return empty.Empty()
        
    #     print("Invalid commit message")
    #     context.cancel()
    #     return
    
    # def execute(self, view_number, sequence_number, m):
    #     # This function is called when a transaction is committed and needs to be executed

    #     if sequence_number-1 in execute_log or sequence_number == 1:
    #         transaction = m.transaction

    #         # If the balance is insufficient, mark the sequence number as executed, but don't actually change the balance
    #         if balance[transaction.sender] >= transaction.amount:
    #             balance[transaction.sender] -= transaction.amount
    #             balance[transaction.receiver] += transaction.amount 
    #         status_log[sequence_number] = 'E'

    #         signature = json.dumps((view_number, m.timestamp, m.client, server_name, json.dumps(balance)), default=str)
    #         signature = sign(signature, private_key)
    #         temp = pbft_pb2.ClientReply(view_number=view_number,
    #                                     timestamp=m.timestamp,
    #                                     client=m.client,
    #                                     server=server_name,
    #                                     balance=balance,
    #                                     signature=signature)
    #         execute_log[sequence_number] = temp
    #         with grpc.insecure_channel('localhost:' + str(client_to_port[m.client])) as channel:
    #             stub = pbft_pb2_grpc.PBFTStub(channel)
    #             try:
    #                 stub.SendClientReply(temp)
    #             except grpc.RpcError as e:
    #                 # print(f"RPC Error: {e.code()}, {e.details()}")
    #                 pass

    #         if sequence_number+1 in execute_queue:
    #             view_number, m = execute_queue[sequence_number+1]
    #             del execute_queue[sequence_number+1]
    #             self.execute(view_number, sequence_number+1, m)
    #     else:
    #         execute_queue[sequence_number] = (view_number, m)

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    twopcbyz_pb2_grpc.add_TwopcbyzServicer_to_server(TwopcbyzServicer(), server)
    server.add_insecure_port('[::]:' + port)
    server.start()
    server.wait_for_termination()

if __name__ == '__main__':
    print(f'{server_name} is live')
    serve()