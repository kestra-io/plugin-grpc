package io.kestra.plugin.grpc;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.X509v3CertificateBuilder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;

import java.io.StringWriter;
import java.math.BigInteger;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.cert.X509Certificate;
import java.util.Date;

/**
 * Generates a throwaway CA, a server certificate (localhost, 127.0.0.1) and a client certificate, PEM-encoded, in memory.
 * Nothing is written to disk so no key material ever lives in the repository.
 */
final class TestCertificates {
    static final TestCertificates INSTANCE = generate();

    private final String caPem;
    private final String serverPem;
    private final String serverKeyPem;
    private final String clientPem;
    private final String clientKeyPem;

    private TestCertificates(String caPem, String serverPem, String serverKeyPem, String clientPem, String clientKeyPem) {
        this.caPem = caPem;
        this.serverPem = serverPem;
        this.serverKeyPem = serverKeyPem;
        this.clientPem = clientPem;
        this.clientKeyPem = clientKeyPem;
    }

    String caPem() {
        return caPem;
    }

    String serverPem() {
        return serverPem;
    }

    String serverKeyPem() {
        return serverKeyPem;
    }

    String clientPem() {
        return clientPem;
    }

    String clientKeyPem() {
        return clientKeyPem;
    }

    private static TestCertificates generate() {
        try {
            var generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(2048);
            var caKeys = generator.generateKeyPair();
            var serverKeys = generator.generateKeyPair();
            var clientKeys = generator.generateKeyPair();

            var caName = new X500Name("CN=Kestra gRPC Test CA");
            var ca = sign(caName, caName, caKeys.getPublic(), caKeys, true, null);

            var serverSans = new GeneralNames(new GeneralName[]{
                new GeneralName(GeneralName.dNSName, "localhost"),
                new GeneralName(GeneralName.iPAddress, "127.0.0.1")
            });
            var server = sign(caName, new X500Name("CN=localhost"), serverKeys.getPublic(), caKeys, false, serverSans);
            var client = sign(caName, new X500Name("CN=kestra-grpc-test-client"), clientKeys.getPublic(), caKeys, false, null);

            return new TestCertificates(pem(ca), pem(server), pem(serverKeys.getPrivate()), pem(client), pem(clientKeys.getPrivate()));
        } catch (Exception e) {
            throw new IllegalStateException("Unable to generate test certificates", e);
        }
    }

    private static X509Certificate sign(X500Name issuer, X500Name subject, java.security.PublicKey publicKey, KeyPair signer, boolean isCa, GeneralNames sans) throws Exception {
        var now = System.currentTimeMillis();
        X509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(
            issuer,
            BigInteger.valueOf(now),
            new Date(now - 60_000),
            new Date(now + 24L * 3600 * 1000),
            subject,
            publicKey
        );
        builder.addExtension(Extension.basicConstraints, true, new BasicConstraints(isCa));
        if (sans != null) {
            builder.addExtension(Extension.subjectAlternativeName, false, sans);
        }
        var holder = builder.build(new JcaContentSignerBuilder("SHA256withRSA").build(signer.getPrivate()));
        return new JcaX509CertificateConverter().getCertificate(holder);
    }

    private static String pem(Object object) throws Exception {
        var out = new StringWriter();
        try (var writer = new JcaPEMWriter(out)) {
            writer.writeObject(object);
        }
        return out.toString();
    }
}
