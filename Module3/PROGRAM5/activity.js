// MongoDB Activity 1: Asset Management
// Run in mongosh: load("Activity1_AssetManagementDB.js")

use("AssetManagementDB");

db.assets.insertMany([
  { assetId: "A101", assetName: "Laptop", category: "IT", assignedTo: "Ravi", status: "Available", purchaseYear: 2024 },
  { assetId: "A102", assetName: "Projector", category: "Electronics", assignedTo: "Meena", status: "Assigned", purchaseYear: 2023 },
  { assetId: "A103", assetName: "Printer", category: "Office", assignedTo: "Kiran", status: "Available", purchaseYear: 2022 }
]);

// Read
db.assets.find();

// Filter
db.assets.find({ status: "Available" });

// Update
db.assets.updateOne(
  { assetId: "A101" },
  { $set: { status: "Assigned", assignedTo: "Anita" } }
);

// Delete one sample asset
db.assets.deleteOne({ assetId: "A103" });

// Verify final documents
db.assets.find();
