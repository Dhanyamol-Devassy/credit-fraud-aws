#!/usr/bin/env python3
import pickle
import m2cgen as m2c

# Load your trained model
model = pickle.load(open("model/fraud_model.pkl", "rb"))

# Convert to pure-Python scoring code
code = m2c.export_to_python(model)

# Write out the generated file
with open("scripts/model_predict.py", "w") as f:
    f.write(code)

print("scripts/model_predict.py generated")
