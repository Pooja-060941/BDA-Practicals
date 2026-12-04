// MongoDB Activity 2: IoT Sensor Data
// Run in mongosh: load("Activity2_IoTDB.js")

use("IoTDB");

db.sensorReadings.insertMany([
  { deviceId: "D101", location: "Room 1", temperature: 28.5, humidity: 62, recordedAt: new Date("2026-11-01T09:00:00Z") },
  { deviceId: "D102", location: "Room 2", temperature: 30.1, humidity: 58, recordedAt: new Date("2026-11-01T09:05:00Z") },
  { deviceId: "D101", location: "Room 1", temperature: 29.0, humidity: 64, recordedAt: new Date("2026-11-01T09:10:00Z") }
]);

// Read all readings
db.sensorReadings.find();

// Find readings where temperature is above 29
db.sensorReadings.find({ temperature: { $gt: 29 } });

// Calculate average temperature
db.sensorReadings.aggregate([
  { $group: { _id: null, averageTemperature: { $avg: "$temperature" } } }
]);

// Update a reading
db.sensorReadings.updateOne(
  { deviceId: "D102" },
  { $set: { location: "Lab 2" } }
);

// Verify
db.sensorReadings.find();
