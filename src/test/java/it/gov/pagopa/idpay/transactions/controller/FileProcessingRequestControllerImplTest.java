package it.gov.pagopa.idpay.transactions.controller;

import it.gov.pagopa.idpay.transactions.dto.DownloadFileResponseDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestListDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingUploadResponseDTO;
import it.gov.pagopa.idpay.transactions.service.FileProcessingRequestQuery;
import it.gov.pagopa.idpay.transactions.service.FileProcessingRequestService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.codec.multipart.FilePart;
import reactor.core.publisher.Mono;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FileProcessingRequestControllerImplTest {

    private static final String REQUEST_TYPE = "TRANSACTIONS_REVOKE";

    @Mock
    private FileProcessingRequestService fileProcessingRequestService;

    @InjectMocks
    private FileProcessingRequestControllerImpl controller;

    @Test
    void shouldDelegateToService() {
        FileProcessingRequestListDTO expected = FileProcessingRequestListDTO.builder().page(0).size(20).build();
        FileProcessingRequestQuery expectedQuery = new FileProcessingRequestQuery(
                "merchant-1",
                null,
                "initiative",
                REQUEST_TYPE,
                "PARTIAL",
                0,
                20,
                "requestDate",
                "DESC"
        );

        when(fileProcessingRequestService.getFileProcessingRequests(expectedQuery)).thenReturn(Mono.just(expected));

        FileProcessingRequestListDTO result = controller.getFileProcessingRequests(
                "merchant-1",
                null,
                "initiative",
                REQUEST_TYPE,
                "PARTIAL",
                0,
                20,
                "requestDate",
                "DESC"
        ).block();

        assertSame(expected, result);
        verify(fileProcessingRequestService).getFileProcessingRequests(expectedQuery);
    }

    @Test
    void shouldDelegateDownloadRequestFileToService() {
        DownloadFileResponseDTO expected = DownloadFileResponseDTO.builder()
                .url("https://signed-url")
                .build();

        when(fileProcessingRequestService.downloadRequestFile("merchant-1", null, "initiative", "request-1"))
                .thenReturn(Mono.just(expected));

        DownloadFileResponseDTO result = controller.downloadRequestFile(
                "merchant-1",
                null,
                "initiative",
                "request-1"
        ).block();

        assertSame(expected, result);
        verify(fileProcessingRequestService).downloadRequestFile("merchant-1", null, "initiative", "request-1");
    }

    @Test
    void shouldDelegateDownloadReportFileToService() {
        DownloadFileResponseDTO expected = DownloadFileResponseDTO.builder()
                .url("https://signed-report-url")
                .build();

        when(fileProcessingRequestService.downloadReportFile("merchant-1", null, "initiative", "request-1"))
                .thenReturn(Mono.just(expected));

        DownloadFileResponseDTO result = controller.downloadReportFile(
                "merchant-1",
                null,
                "initiative",
                "request-1"
        ).block();

        assertSame(expected, result);
        verify(fileProcessingRequestService).downloadReportFile("merchant-1", null, "initiative", "request-1");
    }

    @Test
    void shouldDelegateUploadToService() {
        FilePart filePart = org.mockito.Mockito.mock(FilePart.class);
        FileProcessingUploadResponseDTO expected = FileProcessingUploadResponseDTO.builder()
                .id("request-id")
                .status("IN_PROCESS")
                .requestFileName("Decadute_01012026_101112123.csv")
                .build();

        when(fileProcessingRequestService.uploadFileProcessingRequest("operator1", "initiative", REQUEST_TYPE, filePart))
                .thenReturn(Mono.just(expected));

        FileProcessingUploadResponseDTO result = controller.uploadFileProcessingRequest(
                "operator1",
                "initiative",
                REQUEST_TYPE,
                filePart
        ).block();

        assertSame(expected, result);
        verify(fileProcessingRequestService).uploadFileProcessingRequest("operator1", "initiative", REQUEST_TYPE, filePart);
    }
}

