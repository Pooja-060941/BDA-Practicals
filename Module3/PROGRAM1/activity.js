// MongoDB Activity 4: E-commerce Database
// Run in mongosh: load("Activity4_ecommerceDB.js")

use("ecommerceDB");

db.products.insertMany([
  { productId: "P101", name: "Wireless Mouse", category: "Accessories", price: 599, stock: 25 },
  { productId: "P102", name: "Keyboard", category: "Accessories", price: 999, stock: 15 },
  { productId: "P103", name: "Monitor", category: "Electronics", price: 8500, stock: 8 }
]);

// Display products
db.products.find();

// Find products costing more than 1000
db.products.find({ price: { $gt: 1000 } });

// Sort by price
db.products.find().sort({ price: 1 });

// Update stock
db.products.updateOne(
  { productId: "P101" },
  { $inc: { stock: -2 } }
);

// Total inventory value
db.products.aggregate([
  { $project: { inventoryValue: { $multiply: ["$price", "$stock"] } } },
  { $group: { _id: null, totalInventoryValue: { $sum: "$inventoryValue" } } }
]);

// Verify
db.products.find();
