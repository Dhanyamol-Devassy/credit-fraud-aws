# /opt/airflow/scripts/invoke_lambda_and_assert.py
import boto3, json

def invoke_and_assert():
    """
    Invoke the fraudStreamProcessor Lambda and assert:
      1) HTTP StatusCode == 200
      2) no FunctionError
      3) payload.statusCode == 200
    """
    client = boto3.client("lambda", region_name="us-east-1")
    resp = client.invoke(
        FunctionName="fraudStreamProcessor",
        InvocationType="RequestResponse"
    )

    status = resp.get("StatusCode")
    fn_err = resp.get("FunctionError")
    body   = resp["Payload"].read().decode()

    assert status == 200, f"Bad HTTP status: {status} — {body}"
    assert fn_err is None,  f"Lambda FunctionError: {fn_err} — {body}"

    result = json.loads(body)
    assert result.get("statusCode") == 200, f"App error: {result}"

    return True
