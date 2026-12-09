package it.gov.pagopa.idpay.transactions.storage;

import com.azure.storage.blob.BlobAsyncClient;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobServiceAsyncClient;
import com.azure.storage.blob.models.UserDelegationKey;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.OffsetDateTime;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FileProcessingStorageClientTest {

    @Mock
    private BlobServiceAsyncClient blobServiceAsyncClient;
    @Mock
    private BlobContainerAsyncClient blobContainerAsyncClient;
    @Mock
    private BlobStorageProperties properties;
    @Mock
    private BlobAsyncClient blobAsyncClient;

    private FileProcessingStorageClient storageClient;

    @BeforeEach
    void setUp() {
        when(properties.getInvoiceTokenDurationSeconds()).thenReturn(60);
        storageClient = new FileProcessingStorageClient(blobServiceAsyncClient, blobContainerAsyncClient, properties);
    }

    @Test
    void getFileSignedUrlShouldReturnSignedUrl() {
        when(blobContainerAsyncClient.getBlobAsyncClient("path/file.csv")).thenReturn(blobAsyncClient);
        when(blobServiceAsyncClient.getUserDelegationKey(isNull(), any(OffsetDateTime.class)))
                .thenReturn(Mono.just(new UserDelegationKey().setValue("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")));
        when(blobAsyncClient.generateUserDelegationSas(any(), any())).thenReturn("token");
        when(blobAsyncClient.getBlobUrl()).thenReturn("https://storage/path/file.csv");

        StepVerifier.create(storageClient.getFileSignedUrl("path/file.csv"))
                .expectNext("https://storage/path/file.csv?token")
                .verifyComplete();

        verify(blobContainerAsyncClient).getBlobAsyncClient("path/file.csv");
    }

    @Test
    void deleteIfExistsShouldDelegateToBlobClient() {
        when(blobContainerAsyncClient.getBlobAsyncClient(anyString())).thenReturn(blobAsyncClient);
        when(blobAsyncClient.deleteIfExists()).thenReturn(Mono.just(true));

        StepVerifier.create(storageClient.deleteIfExists("initiative/a/file.csv"))
                .expectNext(true)
                .verifyComplete();

        verify(blobContainerAsyncClient).getBlobAsyncClient("initiative/a/file.csv");
        verify(blobAsyncClient).deleteIfExists();
    }
}

