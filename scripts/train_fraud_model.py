#!/usr/bin/env python3
"""
Trains a RandomForest on the creditcard.csv, saves model+scaler to model/
"""
import os, pickle
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score, confusion_matrix, classification_report
from config import MODEL_DIR

os.makedirs(MODEL_DIR, exist_ok=True)

def main():
    print("Loading raw data for training")
    df = pd.read_csv("data/creditcard.csv")
    X = df.drop(columns=["Class","Time"])
    y = df["Class"]

    print("Scaling features")
    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    print("Splitting train/test")
    X_train, X_test, y_train, y_test = train_test_split(
        X_scaled, y, test_size=0.2, stratify=y, random_state=42
    )

    print("Training RandomForestClassifier")
    model = RandomForestClassifier(n_estimators=100, random_state=42)
    model.fit(X_train, y_train)

    print("Evaluating on 5,000 samples")
    y_pred = model.predict(X_test[:5000])
    print("Accuracy:", accuracy_score(y_test[:5000], y_pred))
    print("Confusion matrix:", confusion_matrix(y_test[:5000], y_pred))
    print(classification_report(y_test[:5000], y_pred, digits=4))

    mpath = os.path.join(MODEL_DIR, "fraud_model.pkl")
    spath = os.path.join(MODEL_DIR, "scaler.pkl")
    pickle.dump(model, open(mpath, "wb"))
    pickle.dump(scaler, open(spath, "wb"))
    logger.info(f"Saved model to {mpath} and scaler to {spath}")

if __name__ == "__main__":
    main()
