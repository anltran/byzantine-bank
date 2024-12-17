# 2pcbyz-anltran

This is the final submission for lab 4.

## Setup

Must use Python 3.7 or higher

Run `$ python -m pip install --upgrade pip` or alternatively use `virtualenv`
```
$ python -m pip install virtualenv
$ virtualenv venv
$ source venv/bin/activate
$ python -m pip install --upgrade pip
```

Run `pip install -r /path/to/requirements.txt` or pip install packages individually as needed

Run `python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. twopcbyz.proto` to generate gRPC files

<!-- ## Configuration

Must have MongoDB running on `localhost` and port `27017`, otherwise modify connection in `server.py` as necessary.

Servers run on ports `50051-50056` and clients on ports `50061-50066`. If there is an issue with these port numbers, modify the `{server/client}_to_port` mappings as needed. Server and client names should match the convention used in the test cases.

Set the file path in `controller.py` to the location of the test case .csv

When Paxos resolves and a transaction still cannot be satified, the client will wait for 2 seconds before issuing the transaction again. If this is too slow, change `paxos_restart_timer` in `client.py`.

## Launch

Run `controller.py` to get everything started. It will take the following steps:
1. Run `init_mongodb.py` to delete the `apaxos` database, create a new one, and seed it with the head transaction block. Each collection represents the datastore of the corresponding server. NOTE: Using MongoDB Compass will make it a lot easier to view the datastore.
1. Parse the csv into sets of transactions.
1. Launch 5 server and 5 client consoles. Unfortunately these may open out of order, leading to a messy experience.
1. The server console has `PrintBalance`, `PrintLog`, `PrintDB`, and `Performance`. The client is not interactive as it only serves to forward transactions from the controller. The controller can start the next set of transactions until there are no more. -->