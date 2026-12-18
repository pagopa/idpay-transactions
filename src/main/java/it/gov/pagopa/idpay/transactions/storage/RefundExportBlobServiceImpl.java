package it.gov.pagopa.idpay.transactions.storage;

import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobServiceAsyncClient;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class RefundExportBlobServiceImpl extends AbstractBlobStorageClient implements RefundExportBlobService {

    public RefundExportBlobServiceImpl(
            BlobServiceAsyncClient blobServiceAsyncClient,
            @Qualifier("refundExportsContainerClient") BlobContainerAsyncClient refundExportsContainerClient,
            BlobStorageProperties properties) {

        super(blobServiceAsyncClient, refundExportsContainerClient, properties.getInvoiceTokenDurationSeconds());
    }
}
