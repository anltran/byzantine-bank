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

c1_shard = set(list(range(1, 1001)))
c2_shard = set(list(range(1001, 2001)))
c3_shard = set(list(range(2001, 3001)))

c1_to_port = {'S1': 50051, 'S2': 50052, 'S3': 50053, 'S4': 50054}
c2_to_port = {'S5': 50055, 'S6': 50056, 'S7': 50057, 'S8': 50058}
c3_to_port = {'S9': 50059, 'S10': 50060, 'S11': 50061, 'S12': 50062}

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

# PBFT Bookkeeping

# { sequence_number : status_code }
status_log = {}

# { (view_number, sequence_number) : PreprepareMessage }
preprepare_log = {}

# { (view_number, sequence_number) : list of PrepareMessages }
prepare_log = defaultdict(list)

# { (view_number, sequence_number) : list of CommitMessages }
commit_log = defaultdict(list)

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

    last_commit_ballot_num = 0
    checksum = 0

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

    def SyncCheck(self, request, context):
        if not self.online or self.byzantine:
            # print(f"Ignoring RPC from {request.sender} because service is offline")
            context.cancel()
            return

        for server, port in cluster_to_port.items():
            if server == server_name:
                continue
            # print(f'Sending <sync, {self.last_commit_ballot_num}> to {server}')
            with grpc.insecure_channel('localhost:' + str(port)) as channel:
                stub = twopcbyz_pb2_grpc.TwopcbyzStub(channel)
                try:
                    update = stub.Sync(twopcbyz_pb2.SyncRequest(sender=server_name, last_commit_ballot_num=self.last_commit_ballot_num))
                    print(f'I must be out of date because I received update: {update}')

                    for entry in update.transactions:
                        transaction = entry.transaction
                        sender_data = collection.find_one({"_id": transaction.sender})
                        receiver_data = collection.find_one({"_id": transaction.receiver})

                        if not sender_data and not receiver_data:
                            print("Sender and receiver ID not found in transaction")
                            continue
                        
                        if sender_data and transaction.amount > sender_data["balance"]:
                            print("Insufficient balance despite synchronizing servers")
                            continue

                        if sender_data:
                            collection.update_one({"_id": transaction.sender}, {"$set": {"balance": sender_data["balance"] - transaction.amount}})
                        if receiver_data:
                            collection.update_one({"_id": transaction.receiver}, {"$set": {"balance": receiver_data["balance"] + transaction.amount}})

                        datastore.append( ( (entry.ballot_num, entry.leader), entry.status, transaction))
                    
                    self.last_commit_ballot_num = update.last_commit_ballot_num

                except grpc.RpcError as e:
                    # print(f"RPC Error: {e.code()}, {e.details()}")
                    pass
        return empty.Empty()
    
    def Sync(self, request, context):
        if not self.online:
            # print(f"Ignoring RPC from {request.sender} because service is offline")
            context.cancel()
            return
        
        # print(f'Received <sync, {request.last_commit_ballot_num}> from {request.sender}')

        if request.last_commit_ballot_num < self.last_commit_ballot_num:
            print(f"Received sync request from out of date server {request.sender}, sending update...")
            transactions = []
            for entry in datastore:
                if entry[0][0] <= request.last_commit_ballot_num:
                    continue
                transactions.append(twopcbyz_pb2.SyncTransaction(ballot_num=entry[0][0], leader=entry[0][1], status=entry[1], transaction=entry[2]))

            return twopcbyz_pb2.UpdateReply(sender=server_name, last_commit_ballot_num=self.last_commit_ballot_num, transactions=transactions)

        # print(f"Ignoring RPC from {request.sender} because last commit ballot num is less than or equal to request")
        context.cancel()
        return

    def SendClientRequest(self, request, context):
        if not self.online:
            # print(f"Ignoring RPC from {request.sender} because service is offline")
            context.cancel()
            return
        
        context.cancel() # Immediately cancel the RPC so that the client doesn't wait on the response

        transaction = request.transaction
        sender_data = collection.find_one({"_id": transaction.sender})
        receiver_data = collection.find_one({"_id": transaction.receiver})

        if sender_data and receiver_data:
            print("Running intra-shard PBFT")
            return self.PBFT(request, 'I')
        
        print(f"Running cross-shard PBFT on ({transaction.sender}, {transaction.receiver}, {transaction.amount})")
        response = self.PBFT(request, 'P')
        # If PBFT succeeds, send prepare to participant cluster, else simply ignore the request
        if response.message == 'OK':
            if transaction.receiver in c1_shard:
                other_cluster = c1_to_port
            elif transaction.receiver in c2_shard:
                other_cluster = c2_to_port
            else:
                other_cluster = c3_to_port

            abort_flag = False
            success_flag = False
            for server, port in other_cluster.items():
                with grpc.insecure_channel('localhost:' + str(port)) as channel:
                    stub = twopcbyz_pb2_grpc.TwopcbyzStub(channel)
                    try:
                        # CRITICAL TODO: Should send 2f+1 commit messages with prepare
                        response = stub.Send2PCPrepare(request)
                        if response.message == 'OK':
                            success_flag = True
                        if response.message == 'ABORT':
                            abort_flag = True
                        # print(f'Received from server: {response}')
                    except grpc.RpcError as e:
                        # print(f"RPC Error: {e.code()}, {e.details()}")
                        pass
            
            if abort_flag:
                # CRITICAL TODO: Should check for 2f+1 abort messages
                print(f"Received abort from participant cluster for ({transaction.sender}, {transaction.receiver}, {transaction.amount}). Running PBFT on abort...")
                return self.PBFT(request, 'A')

            elif success_flag:
                # CRITICAL TODO: Should check for 2f+1 commit messages with prepared
                print(f"Received prepared from participant cluster for ({transaction.sender}, {transaction.receiver}, {transaction.amount}). Running PBFT on commit...")
                response = self.PBFT(request, 'C')
                if response.message == 'OK':
                    for server, port in other_cluster.items():
                        with grpc.insecure_channel('localhost:' + str(port)) as channel:
                            stub = twopcbyz_pb2_grpc.TwopcbyzStub(channel)
                            try:
                                response = stub.Send2PCCommit(request)
                                # print(f'Received from server: {response}')
                            except grpc.RpcError as e:
                                # print(f"RPC Error: {e.code()}, {e.details()}")
                                pass
                else:
                    print(f"Received abort from participant cluster for ({transaction.sender}, {transaction.receiver}, {transaction.amount}) while committing. Running PBFT on abort...")
                    return self.PBFT(request, 'A')
        

    def Send2PCPrepare(self, request, context):
        # WARN TODO: Should validate 2f+1 commit messages
        if server_name in ['S1', 'S5', 'S9']: # WARN TODO: Shouldn't be hardcoding this
            print(f"Received cross-shard prepare for ({request.transaction.sender}, {request.transaction.receiver}, {request.transaction.amount}). Running PBFT...")
            response = self.PBFT(request, 'P')
            if response.message == 'ABORT':
                print(f"Received abort for ({request.transaction.sender}, {request.transaction.receiver}, {request.transaction.amount}). Running PBFT on abort...")
                self.PBFT(request, 'A')
            return response
        return twopcbyz_pb2.ServerMessage(message="Not the leader of the cluster")
    
    def Send2PCCommit(self, request, context):
        if server_name in ['S1', 'S5', 'S9']: # WARN TODO: Shouldn't be hardcoding this
            print(f"Received cross-shard commit for ({request.transaction.sender}, {request.transaction.receiver}, {request.transaction.amount}). Running PBFT...")
            response = self.PBFT(request, 'C')
            if response.message == 'ABORT':
                print(f"Received abort for ({request.transaction.sender}, {request.transaction.receiver}, {request.transaction.amount}) while committing. Running PBFT on abort...")
                self.PBFT(request, 'A')
            return response
        return twopcbyz_pb2.ServerMessage(message="Not the leader of the cluster")
        
    def PBFT(self, request, status):

        message = json.dumps( (request.client, request.timestamp, request.transaction), default=str)
        if verify(message, request.signature, public_keys[request.client]):

            transaction = request.transaction
            sender_data = collection.find_one({"_id": transaction.sender})
            receiver_data = collection.find_one({"_id": transaction.receiver})
            if status not in ['C', 'A'] and ((sender_data and lock_table[transaction.sender]) or (receiver_data and lock_table[transaction.receiver])):
                print("Failed to acquire locks. Ignoring client request...")
                return twopcbyz_pb2.ServerMessage(message="ABORT")

            if status not in ['C', 'A'] and sender_data and transaction.amount > sender_data["balance"]:
                print("Insufficient balance. Ignoring client request...")
                return twopcbyz_pb2.ServerMessage(message="ABORT")
            
            if sender_data:
                lock_table[transaction.sender] = True
            if receiver_data:
                lock_table[transaction.receiver] = True

            sequence_number = self.sequence_number
            self.sequence_number += 1

            h = sha256()
            h.update(message.encode())
            message_digest = h.digest()
            signature = json.dumps( (self.view_number, sequence_number, message_digest, status), default=str)
            signature = sign(signature, private_key)
            temp = twopcbyz_pb2.PreprepareMessage(view_number=self.view_number,
                                                sequence_number=sequence_number,
                                                message_digest=message_digest,
                                                signature=signature,
                                                status=status,
                                                m=request,
                                                server=server_name,
                                            )

            preprepare_log[(self.view_number, sequence_number)] = temp
            status_log[sequence_number] = 'PP'

            responses = []
            for server, port in cluster_to_port.items():
                if server == server_name:
                    continue
                with grpc.insecure_channel('localhost:' + str(port)) as channel:
                    stub = twopcbyz_pb2_grpc.TwopcbyzStub(channel)
                    try:
                        responses.append(stub.SendPreprepare(temp))
                        # print(f'Received from server: {response}')
                    except grpc.RpcError as e:
                        # print(f"RPC Error: {e.code()}, {e.details()}")
                        pass

            quorum = 0
            for response in responses:
                if (response.view_number, response.sequence_number) not in preprepare_log:
                    print("No matching pre-prepare message while verifying prepare message")
                    continue

                preprepare = preprepare_log[(response.view_number, response.sequence_number)]
                signature = json.dumps( (response.view_number, response.sequence_number, response.message_digest, response.status, response.server), default=str)
                if (verify(signature, response.signature, public_keys[response.server]) and
                    response.view_number == self.view_number and
                    preprepare.view_number == response.view_number and
                    preprepare.sequence_number == response.sequence_number and
                    preprepare.message_digest == response.message_digest and
                    preprepare.status == response.status):

                    prepare_log[(response.view_number, response.sequence_number)].append(response)
                    quorum += 1
                else:
                    print("Invalid prepare message")

            # If quorum is achieved, send out prepare messages
            # Technically should send signatures as certificate, but verifying that is too much work
            if quorum >= 2:
                status_log[sequence_number] = 'P'
                signature = json.dumps( (preprepare.view_number, preprepare.sequence_number, preprepare.message_digest, preprepare.status, server_name), default=str)
                signature = sign(signature, private_key)
                temp = twopcbyz_pb2.PrepareMessage(view_number=preprepare.view_number,
                                                sequence_number=preprepare.sequence_number,
                                                message_digest=preprepare.message_digest,
                                                status=preprepare.status,
                                                server=server_name,
                                                signature=signature)
                
                responses = []
                for server, port in cluster_to_port.items():
                    if server == server_name:
                        continue
                    with grpc.insecure_channel('localhost:' + str(port)) as channel:
                        stub = twopcbyz_pb2_grpc.TwopcbyzStub(channel)
                        try:
                            responses.append(stub.SendPrepare(temp))
                            # print(f'Received from server commit: {response}')
                        except grpc.RpcError as e:
                            # print(f"RPC Error: {e.code()}, {e.details()}")
                            pass
                
                quorum = 0
                for response in responses:
                    if (response.view_number, response.sequence_number) not in preprepare_log:
                        print("No matching pre-prepare message while verifying commit message")
                        continue

                    preprepare = preprepare_log[(response.view_number, response.sequence_number)]
                    signature = json.dumps( (response.view_number, response.sequence_number, response.message_digest, response.status, response.server), default=str)
                    if (verify(signature, response.signature, public_keys[response.server]) and
                        response.view_number == self.view_number and
                        preprepare.view_number == response.view_number and
                        preprepare.sequence_number == response.sequence_number and
                        preprepare.message_digest == response.message_digest and
                        preprepare.status == response.status):

                        commit_log[(response.view_number, response.sequence_number)].append(response)
                        quorum += 1
                    else:
                        print("Invalid commit message")

                if quorum >= 2:
                    status_log[sequence_number] = 'C'
                    self.execute(response.view_number, response.sequence_number, preprepare.m, preprepare.status)
                    signature = json.dumps( (preprepare.view_number, preprepare.sequence_number, preprepare.message_digest, preprepare.status, server_name), default=str)
                    signature = sign(signature, private_key)
                    temp = twopcbyz_pb2.CommitMessage(view_number=preprepare.view_number,
                                                sequence_number=preprepare.sequence_number,
                                                message_digest=preprepare.message_digest,
                                                status=preprepare.status,
                                                server=server_name,
                                                signature=signature)
                    for server, port in cluster_to_port.items():
                        if server == server_name:
                            continue
                        with grpc.insecure_channel('localhost:' + str(port)) as channel:
                            stub = twopcbyz_pb2_grpc.TwopcbyzStub(channel)
                            try:
                                response = stub.SendCommit(temp)
                            except grpc.RpcError as e:
                                # print(f"RPC Error: {e.code()}, {e.details()}")
                                pass
                else:
                    print("Failed to reach quorum with commit messages")
                    return twopcbyz_pb2.ServerMessage(message='ABORT')
            else:
                print("Failed to reach quorum with prepare messages")
                return twopcbyz_pb2.ServerMessage(message='ABORT')

            return twopcbyz_pb2.ServerMessage(message='OK')
        else:
            return twopcbyz_pb2.ServerMessage(message='Failed to verify signature')
    
    def SendPreprepare(self, request, context):
        if not self.online:
            # print(f"Ignoring RPC from {request.server} because service is offline")
            context.cancel()
            return
        
        signature = json.dumps( (request.view_number, request.sequence_number, request.message_digest, request.status), default=str)
        
        m = request.m
        m_digest = json.dumps( (m.client, m.timestamp, m.transaction), default=str)
        h = sha256()
        h.update(m_digest.encode())
        m_digest = h.digest()
 
        if (verify(signature, request.signature, public_keys[request.server]) and 
            m_digest == request.message_digest):

            if self.checksum != ((request.sequence_number * (request.sequence_number-1)) // 2):
                print("Checksum failed")
                context.cancel()
                return
            
            self.checksum += request.sequence_number
            status_log[request.sequence_number] = 'PP'
            if self.byzantine:
                print(f"Ignoring RPC from {request.server} because I am Byzantine and don't send prepare messages")
                context.cancel()
                return
            preprepare_log[(request.view_number, request.sequence_number)] = request

            transaction = m.transaction
            sender_data = collection.find_one({"_id": transaction.sender})
            receiver_data = collection.find_one({"_id": transaction.receiver})
            # This block shouldn't run because if the locks were taken, the leader would've failed first
            if request.status not in ['C', 'A'] and ((sender_data and lock_table[transaction.sender]) or (receiver_data and lock_table[transaction.receiver])):
                print("Failed to acquire locks. Ignoring client request...")
                return twopcbyz_pb2.ServerMessage(message="ABORT")
            if sender_data:
                lock_table[transaction.sender] = True
            if receiver_data:
                lock_table[transaction.receiver] = True

            signature = json.dumps( (request.view_number, request.sequence_number, request.message_digest, request.status, server_name), default=str)
            signature = sign(signature, private_key)
            return twopcbyz_pb2.PrepareMessage(view_number=request.view_number,
                                                sequence_number=request.sequence_number,
                                                message_digest=request.message_digest,
                                                status=request.status,
                                                server=server_name,
                                                signature=signature
                                            )
        
        print("Denying pre-prepare message")
        context.cancel()
        return

    def SendPrepare(self, request, context):
        if not self.online:
            # print(f"Ignoring RPC from {request.server} because service is offline")
            context.cancel()
            return

        if (request.view_number, request.sequence_number) not in preprepare_log:
            print("No matching pre-prepare message")
            context.cancel()
            return

        preprepare = preprepare_log[(request.view_number, request.sequence_number)]
        signature = json.dumps( (request.view_number, request.sequence_number, request.message_digest, request.status, request.server), default=str)
        if (verify(signature, request.signature, public_keys[request.server]) and
            request.view_number == self.view_number and
            preprepare.view_number == request.view_number and
            preprepare.sequence_number == request.sequence_number and
            preprepare.message_digest == request.message_digest and
            preprepare.status == request.status):

            status_log[request.sequence_number] = 'P'
            prepare_log[(request.view_number, request.sequence_number)].append(request)
            
            signature = json.dumps( (preprepare.view_number, preprepare.sequence_number, preprepare.message_digest, preprepare.status, server_name), default=str)
            signature = sign(signature, private_key)
            return twopcbyz_pb2.CommitMessage(view_number=preprepare.view_number,
                                            sequence_number=preprepare.sequence_number,
                                            message_digest=preprepare.message_digest,
                                            status=preprepare.status,
                                            server=server_name,
                                            signature=signature)
        
        print("Invalid prepare message")
        context.cancel()
        return
    
    def SendCommit(self, request, context):
        if not self.online:
            # print(f"Ignoring RPC from {request.server} because service is offline")
            context.cancel()
            return

        if (request.view_number, request.sequence_number) not in preprepare_log:
            print("No matching pre-prepare message")
            context.cancel()
            return
        
        preprepare = preprepare_log[(request.view_number, request.sequence_number)]
        signature = json.dumps( (request.view_number, request.sequence_number, request.message_digest, request.status, request.server), default=str)
        if (verify(signature, request.signature, public_keys[request.server]) and
            request.view_number == self.view_number and
            preprepare.view_number == request.view_number and
            preprepare.sequence_number == request.sequence_number and
            preprepare.message_digest == request.message_digest and
            preprepare.status == request.status):

            status_log[request.sequence_number] = 'C'
            commit_log[(request.view_number, request.sequence_number)].append(request)
            self.execute(request.view_number, request.sequence_number, preprepare.m, preprepare.status)
            return empty.Empty()
        
        print("Invalid commit message")
        context.cancel()
        return
    
    def execute(self, view_number, sequence_number, m, status):
        # This function is called when a transaction is committed and needs to be executed

        # if sequence_number-1 in execute_log or sequence_number == 1:
        transaction = m.transaction

        sender_data = collection.find_one({"_id": transaction.sender})
        receiver_data = collection.find_one({"_id": transaction.receiver})

        if sender_data:
            if status == 'P':
                wal[sequence_number] = (transaction.sender, sender_data["balance"], sender_data["balance"] - transaction.amount)
            if status == 'I' or status == 'P':
                collection.update_one({"_id": transaction.sender}, {"$set": {"balance": sender_data["balance"] - transaction.amount}})
            if status == 'C':
                i = sequence_number - 1
                while i > 0 and wal:
                    if i in wal and wal[i][0] == transaction.sender:
                        del wal[i]
                        break
                    i -= 1
                lock_table[transaction.sender] = False
            if status == 'A':
                i = sequence_number - 1
                while i > 0 and wal:
                    if i in wal and wal[i][0] == transaction.sender:
                        client, old_value, new_value = wal[i]
                        collection.update_one({"_id": client}, {"$set": {"balance": old_value}})
                        break
                    i -= 1
                lock_table[transaction.sender] = False

        if receiver_data:
            if status == 'P':
                wal[sequence_number] = (transaction.receiver, receiver_data["balance"], receiver_data["balance"] + transaction.amount)
            if status == 'I' or status == 'P':
                collection.update_one({"_id": transaction.receiver}, {"$set": {"balance": receiver_data["balance"] + transaction.amount}})
            if status == 'C':
                i = sequence_number - 1
                while i > 0 and wal:
                    if i in wal and wal[i][0] == transaction.receiver:
                        del wal[i]
                        break
                    i -= 1
                lock_table[transaction.receiver] = False
            if status == 'A':
                i = sequence_number - 1
                while i > 0 and wal:
                    if i in wal and wal[i][0] == transaction.receiver:
                        client, old_value, new_value = wal[i]
                        collection.update_one({"_id": client}, {"$set": {"balance": old_value}})
                        break
                    i -= 1
                lock_table[transaction.receiver] = False

        if server_name in c1:
            x = 0
        elif server_name in c2:
            x = 1
        else:
            x = 2
        datastore.append(( (sequence_number, f'S{(x*4)+view_number}'), status, transaction ))
        self.last_commit_ballot_num = sequence_number
        status_log[sequence_number] = 'E'

            # CRITICAL TODO: Supposed to send client reply, but skip for now
            # signature = json.dumps((view_number, m.timestamp, m.client, server_name, json.dumps(balance)), default=str)
            # signature = sign(signature, private_key)
            # temp = pbft_pb2.ClientReply(view_number=view_number,
                                        # timestamp=m.timestamp,
                                        # client=m.client,
                                        # server=server_name,
                                        # balance=balance,
                                        # signature=signature)
            # execute_log[sequence_number] = temp
            # with grpc.insecure_channel('localhost:' + str(client_to_port[m.client])) as channel:
                # stub = pbft_pb2_grpc.PBFTStub(channel)
                # try:
                    # stub.SendClientReply(temp)
                # except grpc.RpcError as e:
                    # print(f"RPC Error: {e.code()}, {e.details()}")
                    # pass

        #     if sequence_number+1 in execute_queue:
        #         view_number, m = execute_queue[sequence_number+1]
        #         del execute_queue[sequence_number+1]
        #         self.execute(view_number, sequence_number+1, m)
        # else:
        #     execute_queue[sequence_number] = (view_number, m)

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    twopcbyz_pb2_grpc.add_TwopcbyzServicer_to_server(TwopcbyzServicer(), server)
    server.add_insecure_port('[::]:' + port)
    server.start()
    server.wait_for_termination()

if __name__ == '__main__':
    print(f'{server_name} is live')
    serve()