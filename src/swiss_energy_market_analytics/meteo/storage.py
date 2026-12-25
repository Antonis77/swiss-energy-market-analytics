import logging
from pathlib import Path

from azure.core.credentials import TokenCredential
from azure.core.exceptions import ResourceExistsError
from azure.identity import AzureCliCredential
from azure.storage.blob import BlobServiceClient

logger = logging.getLogger(__name__)


class MeteoStorage:
    CONTAINER = "bronze"
    PREFIX = "meteo"

    def __init__(
        self,
        account_name: str,
        credential: TokenCredential | None = None,
    ):
        self.credential = (
            credential if credential is not None
            else AzureCliCredential()
        )

        self.client = BlobServiceClient(
            account_url=f"https://{account_name}.blob.core.windows.net",
            credential=self.credential,
        )

    def upload(self, file_path: Path) -> str:
        blob_name = f"{self.PREFIX}/{file_path.name}"

        blob_client = self.client.get_blob_client(
            container=self.CONTAINER,
            blob=blob_name,
        )

        try:
            with file_path.open("rb") as file:
                blob_client.upload_blob(
                    file,
                    overwrite=False,
                )

            logger.info(f"Uploaded GRIB file: {blob_name}")

        except ResourceExistsError:
            logger.info(f"GRIB file already exists: {blob_name}")

        return blob_name

    def exists(self, filename: str) -> bool:
        blob_client = self.client.get_blob_client(
            container=self.CONTAINER,
            blob=f"{self.PREFIX}/{filename}",
        )

        return blob_client.exists()