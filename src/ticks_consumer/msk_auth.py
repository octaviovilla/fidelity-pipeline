"""MSK IAM sign-in for kafka-python, shared by consumer.py and create_topic.py.

kafka-python's sasl_oauth_token_provider expects an object with a token()
method. Each call signs a fresh short-lived token with the pod's current AWS
credentials, which come from EKS Pod Identity.
"""
import os

REGION = os.environ.get("AWS_REGION", "us-east-1")


class MSKTokenProvider:
    def token(self) -> str:
        from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

        token, _expiry_ms = MSKAuthTokenProvider.generate_auth_token(REGION)
        return token


def kafka_auth_kwargs() -> dict:
    """Connection settings every kafka-python client here needs."""
    return {
        "bootstrap_servers": os.environ["MSK_BOOTSTRAP_SERVERS"].split(","),
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "OAUTHBEARER",
        "sasl_oauth_token_provider": MSKTokenProvider(),
    }
