package com.powerjob.archive.core.domain;

/** OSS 发现结果按对象版本和真实 SHA 建立源数据身份，cachePath 仅记录已经落盘的本机副本。 */
public record DiscoveredObject(
        String bucketName, String objectKey, String objectVersion, String etag,
        long size, String sha256, String cachePath) {
    public DiscoveredObject(String bucketName, String objectKey, String objectVersion, String etag,
                            long size, String sha256) {
        this(bucketName, objectKey, objectVersion, etag, size, sha256, null);
    }

    public String sourceUri() {
        return "oss://" + bucketName + "/" + objectKey;
    }
}
