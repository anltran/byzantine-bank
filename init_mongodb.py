from pymongo import MongoClient

client = MongoClient('localhost', 27017)

client.drop_database('twopcbyz')
print("twopcbyz deleted successfully")

db = client['twopcbyz']
print("twopcbyz database created")

C1 = ['S1', 'S2', 'S3', 'S4']
C2 = ['S5', 'S6', 'S7', 'S8']
C3 = ['S9', 'S10', 'S11', 'S12']

for i in range(1, 1001):
    doc = {
        "_id": i,
        "balance": 10
    }

    for collection in C1:
        db[collection].insert_one(doc)

print("C1 collections created")

for i in range(1001, 2001):
    doc = {
        "_id": i,
        "balance": 10
    }

    for collection in C2:
        db[collection].insert_one(doc)

print("C2 collections created")

for i in range(2001, 3001):
    doc = {
        "_id": i,
        "balance": 10
    }

    for collection in C3:
        db[collection].insert_one(doc)

print("C3 collections created")
