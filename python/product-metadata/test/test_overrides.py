def test_org_md_overrides(test_overrides_dataset, test_dcpy_product, org_md):
    """Test that dataset attributes override product and org defaults correctly."""
    # Display name is both a product and dataset field. However, the product.display_name
    # should not act as a default for the dataset
    assert (
        test_overrides_dataset.attributes.display_name
        != test_dcpy_product.metadata.attributes.display_name
    ), "Product-level attribute `display_name` should not be overridden."

    assert (
        test_overrides_dataset.attributes.publishing_frequency
        == "Test Dataset Frequency"
    ), "Dataset pub-freq should not be affected by the product defaults."

    assert (
        test_overrides_dataset.attributes.publishing_purpose
        == test_dcpy_product.metadata.dataset_defaults.publishing_purpose
    ), "The missing field `publishing_purpose` should use the product-level default"

    assert (
        test_overrides_dataset.attributes.agency == "Department of City Planning (DCP)"
    ), "The field `agency` should use the org-level default"
