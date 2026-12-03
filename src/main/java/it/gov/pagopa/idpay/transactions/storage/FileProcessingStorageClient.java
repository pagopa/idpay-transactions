package it.gov.pagopa.idpay.transactions.storage;

import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobServiceAsyncClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

@Component
public class FileProcessingStorageClient extends AbstractBlobStorageClient {

    public FileProcessingStorageClient(
            BlobServiceAsyncClient blobServiceAsyncClient,
            @Qualifier("fileProcessingContainerClient") BlobContainerAsyncClient blobContainerClient,
            BlobStorageProperties properties) {

        super(
                blobServiceAsyncClient,
                blobContainerClient,
                properties.getInvoiceTokenDurationSeconds()
        );
    }
}

