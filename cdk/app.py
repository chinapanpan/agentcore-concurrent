import os
import aws_cdk as cdk
from aws_cdk import aws_bedrockagentcore as ac, aws_dynamodb as ddb, aws_ecr_assets as assets, aws_iam as iam


class Stack(cdk.Stack):
    def __init__(self, scope, id, **kw):
        super().__init__(scope, id, **kw)
        table = ddb.Table(self, "Chats", billing_mode=ddb.BillingMode.PAY_PER_REQUEST,
                          partition_key=ddb.Attribute(name="pk", type=ddb.AttributeType.STRING),
                          sort_key=ddb.Attribute(name="sk", type=ddb.AttributeType.STRING),
                          removal_policy=cdk.RemovalPolicy.RETAIN)
        cdk.CfnOutput(self, "TableName", value=table.table_name)
        image = assets.DockerImageAsset(
            self, "AgentImage", directory=os.path.join(os.path.dirname(os.path.abspath(__file__)), "../agent"),
            platform=assets.Platform.LINUX_ARM64, outputs=["type=docker"], exclude=["__pycache__"])
        # Same image, three resource/lifecycle settings.
        for name, memory, life in [("default", None, None),       # 2 vCPU / 8 GB, cannot burst
                                   ("flex", 8, None),             # baseline 2C8G, peak 8C32G
                                   ("shortlife", None, 180)]:     # exercises maxLifetime expiry
            # The service checks ECR access at create time, so grant pull on the role before the runtime exists.
            role = iam.Role(self, f"{name.capitalize()}Role", assumed_by=iam.ServicePrincipal("bedrock-agentcore.amazonaws.com"))
            image.repository.grant_pull(role)
            rt = ac.Runtime(self, name.capitalize(), runtime_name=f"concurrent_{name}", execution_role=role,
                            agent_runtime_artifact=ac.AgentRuntimeArtifact.from_ecr_repository(image.repository, image.image_tag),
                            platform_version=ac.PlatformVersion.V2,
                            minimum_memory=cdk.Size.gibibytes(memory) if memory else None,
                            lifecycle_configuration=ac.LifecycleConfiguration(
                                idle_runtime_session_timeout=cdk.Duration.seconds(60 if life else 900),
                                max_lifetime=cdk.Duration.seconds(life or 28800)),
                            environment_variables={"TABLE_NAME": table.table_name})
            table.grant_read_write_data(rt)
            rt.add_to_role_policy(iam.PolicyStatement(
                actions=["bedrock-mantle:CreateInference", "bedrock-mantle:CallWithBearerToken"], resources=["*"]))
            cdk.CfnOutput(self, f"Arn{name}", value=rt.agent_runtime_arn)


app = cdk.App()
Stack(app, "AgentCoreConcurrent", env=cdk.Environment(
    account=os.environ.get("CDK_DEFAULT_ACCOUNT"), region=os.environ.get("AWS_REGION", "us-west-2")))
app.synth()
