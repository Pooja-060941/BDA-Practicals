import csv
import json
import os
import re
from collections import Counter, defaultdict

# 1. Analyze structured data (CSV)
print("\n--- STRUCTURED DATA: CUSTOMERS ---")

membership_data = defaultdict(list)

with open("customers.csv", "r") as file:
    reader = csv.DictReader(file)

    for row in reader:
        membership_data[row["membership"]].append(int(row["age"]))

for membership, ages in membership_data.items():
    average_age = sum(ages) / len(ages)
    print(f"{membership}: {len(ages)} customers, Average age: {average_age:.2f}")


# 2. Analyze semi-structured data (JSON)
print("\n--- SEMI-STRUCTURED DATA: TRANSACTIONS ---")

with open("transactions.json", "r") as file:
    transactions = json.load(file)

successful = 0
revenue = 0
payment_modes = Counter()
coupons = 0

for transaction in transactions:
    payment = transaction["payment"]

    if payment["status"] == "Success":
        successful += 1
        revenue += transaction["amount"]

    payment_modes[payment["mode"]] += 1

    if "coupon" in transaction:
        coupons += 1

print("Total transactions:", len(transactions))
print("Successful transactions:", successful)
print("Successful transaction revenue: Rs.", revenue)
print("Payment modes:", dict(payment_modes))
print("Transactions with coupon:", coupons)


# 3. Analyze unstructured data (TXT)
print("\n--- UNSTRUCTURED DATA: REVIEWS ---")

with open("reviews.txt", "r") as file:
    reviews = file.read().lower()

words = re.findall(r"\b[a-z]+\b", reviews)

positive_words = ["excellent", "fast", "happy", "amazing", "good", "wonderful"]
negative_words = ["bad", "poor", "damaged"]

positive_count = sum(words.count(word) for word in positive_words)
negative_count = sum(words.count(word) for word in negative_words)

print("Total words:", len(words))
print("Positive word count:", positive_count)
print("Negative word count:", negative_count)


# 4. Compare file sizes
print("\n--- FILE SIZE COMPARISON ---")

for filename in ["customers.csv", "transactions.json", "reviews.txt"]:
    size = os.path.getsize(filename)
    print(f"{filename}: {size} bytes")
