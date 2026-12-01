use convert_case::{Case, Casing};
use proc_macro2::{Span, TokenStream};
use quote::{ToTokens, quote};
use syn::{
    Attribute, Error, ExprClosure, Field, Fields, GenericParam, Generics,
    Ident, Index, Meta, Result, Token, Type, TypeParam, Variant, Visibility,
    WhereClause,
    parse::{Parse, ParseStream, Parser},
    punctuated::Punctuated,
    token::Comma,
};

#[proc_macro_derive(Store, attributes(store))]
pub fn derive_store(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = syn::parse_macro_input!(input as Model);
    input
        .expand()
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

#[proc_macro_derive(Patch, attributes(store, patch))]
pub fn derive_patch(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = syn::parse_macro_input!(input as PatchModel);
    input
        .expand()
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// Removes all constraints from generics arguments list.
///
/// # Example
///
/// ```rust,ignore
/// struct Data<
///     'a,
///     T1: ToString + PatchField,
///     T2: PatchField,
///     T3: 'static + PatchField,
///     T4,
/// >
/// where
///     T3: ToString,
///     T4: ToString + PatchField,
/// {
///     data1: &'a T1,
///     data2: T2,
///     data3: T3,
///     data4: T4,
/// }
/// ```
///
/// For the struct above the `[syn::DeriveInput::parse]` will return the instance of [syn::Generics]
/// which will conceptually look like this
///
/// ```text
/// Generics:
///     params:
///        [
///           'a,
///            T1: ToString + PatchField,
///            T2: PatchField,
///            T3: 'static + PatchField,
///            T4,
///        ]
///      where_clause:
///        [
///            T3: ToString,
///            T4: ToString + PatchField,
///        ]
/// ```
///
/// This method would return a new instance of [syn::Generics] which will conceptually look like this
///
/// ```text
/// Generics:
///     params:
///       [
///           'a,
///           T1,
///           T2,
///           T3,
///           T4,
///       ]
///      where_clause:
///       []
/// ```
///
/// This is useful when you want to use a generic arguments list for `impl` sections for type definitions.
fn remove_constraint_from_generics(generics: &Generics) -> Generics {
    let mut new_generics = generics.clone();

    // remove contraints directly placed in the generic arguments list
    //
    // For generics for `struct A<T: MyTrait>` the `T: MyTrait` becomes `T`
    for param in new_generics.params.iter_mut() {
        match param {
            GenericParam::Lifetime(lifetime) => {
                lifetime.bounds.clear(); // remove bounds
                lifetime.colon_token = None;
            }
            GenericParam::Type(type_param) => {
                type_param.bounds.clear(); // remove bounds
                type_param.colon_token = None;
                type_param.default = None;
            }
            GenericParam::Const(const_param) => {
                // replaces const generic with type param without bounds which is basically an `ident` token
                *param = GenericParam::Type(TypeParam {
                    attrs: const_param.attrs.clone(),
                    ident: const_param.ident.clone(),
                    colon_token: None,
                    bounds: Punctuated::new(),
                    default: None,
                });
            }
        }
    }

    new_generics.where_clause = None; // remove where clause

    new_generics
}

struct Model {
    vis: Visibility,
    name: Ident,
    generics: Generics,
    ty: ModelTy,
}

enum ModelTy {
    Struct { fields: Vec<Field> },
    Enum { variants: Vec<Variant> },
}

impl Parse for Model {
    fn parse(input: ParseStream) -> Result<Self> {
        let input = syn::DeriveInput::parse(input)?;

        let ty = match input.data {
            syn::Data::Struct(s) => {
                let fields = match s.fields {
                    syn::Fields::Unit => {
                        return Err(Error::new_spanned(
                            s.semi_token,
                            "unit structs are not supported",
                        ));
                    }
                    syn::Fields::Named(fields) => {
                        fields.named.into_iter().collect::<Vec<_>>()
                    }
                    syn::Fields::Unnamed(fields) => {
                        fields.unnamed.into_iter().collect::<Vec<_>>()
                    }
                };

                ModelTy::Struct { fields }
            }
            syn::Data::Enum(e) => ModelTy::Enum {
                variants: e.variants.into_iter().collect(),
            },
            _ => {
                return Err(Error::new(
                    Span::call_site(),
                    "only structs and enums can be used with `Store`",
                ));
            }
        };

        Ok(Self {
            vis: input.vis,
            generics: input.generics,
            name: input.ident,
            ty,
        })
    }
}

#[derive(Clone)]
enum SubfieldMode {
    Keyed(Box<ExprClosure>, Box<Type>),
    Skip,
}

impl Parse for SubfieldMode {
    fn parse(input: syn::parse::ParseStream) -> syn::Result<Self> {
        let mode: Ident = input.parse()?;
        if mode == "key" {
            let _col: Token![:] = input.parse()?;
            let ty: Type = input.parse()?;
            let _eq: Token![=] = input.parse()?;
            let closure: ExprClosure = input.parse()?;
            Ok(SubfieldMode::Keyed(Box::new(closure), Box::new(ty)))
        } else if mode == "skip" {
            Ok(SubfieldMode::Skip)
        } else {
            Err(input.error("expected `key: <Type> = <closure>`"))
        }
    }
}

impl Model {
    fn expand(&self) -> Result<TokenStream> {
        let library_path = quote! { reactive_stores };
        let Model {
            vis,
            name,
            generics,
            ty,
        } = &self;
        let any_store_field = Ident::new("AnyStoreField", Span::call_site());
        let trait_name = Ident::new(&format!("{name}StoreFields"), name.span());
        let clear_generics = remove_constraint_from_generics(generics);
        let params = &generics.params;
        let clear_params = &clear_generics.params;
        let generics_with_orig = quote! { <#any_store_field, #params> };
        let where_with_orig = {
            generics
                .where_clause
                .as_ref()
                .map(|w| {
                    let WhereClause {
                        where_token,
                        predicates,
                    } = &w;
                    quote! {
                        #where_token
                            #any_store_field: #library_path::StoreField<Value = #name < #clear_params > >,
                            #predicates
                    }
                })
                .unwrap_or_else(|| quote! { where #any_store_field: #library_path::StoreField<Value = #name < #clear_params > > })
        };

        // define an extension trait that matches this struct
        // and implement that trait for all StoreFields
        let (trait_fields, read_fields): (Vec<_>, Vec<_>) = ty.to_field_data(
            &library_path,
            generics,
            &clear_generics,
            &any_store_field,
            name,
        )?;

        // read access
        Ok(quote! {
            #[allow(missing_docs)]
            #vis trait #trait_name <AnyStoreField, #params>
            #where_with_orig
            {
                #(#trait_fields)*
            }

            #[automatically_derived]
            impl #generics_with_orig #trait_name <AnyStoreField, #clear_params> for AnyStoreField
            #where_with_orig
            {
               #(#read_fields)*
            }
        })
    }
}

impl ModelTy {
    fn to_field_data(
        &self,
        library_path: &TokenStream,
        generics: &Generics,
        clear_generics: &Generics,
        any_store_field: &Ident,
        name: &Ident,
    ) -> Result<(Vec<TokenStream>, Vec<TokenStream>)> {
        match self {
            ModelTy::Struct { fields } => fields
                .iter()
                .enumerate()
                .map(|(idx, field)| {
                    let Field {
                        ident, ty, attrs, ..
                    } = &field;
                    let modes = parse_store_modes(attrs)?;

                    Ok((
                        field_to_tokens(
                            idx,
                            false,
                            modes.as_deref(),
                            library_path,
                            ident.as_ref(),
                            generics,
                            clear_generics,
                            any_store_field,
                            name,
                            ty,
                        )?,
                        field_to_tokens(
                            idx,
                            true,
                            modes.as_deref(),
                            library_path,
                            ident.as_ref(),
                            generics,
                            clear_generics,
                            any_store_field,
                            name,
                            ty,
                        )?,
                    ))
                })
                .collect::<Result<Vec<_>>>()
                .map(|fields| fields.into_iter().unzip()),
            ModelTy::Enum { variants } => {
                let width = enum_field_width(variants);
                variants
                    .iter()
                    .enumerate()
                    .map(|(index, variant)| {
                        let offset = width * (index + 1);
                        Ok((
                            variant_to_tokens(
                                false,
                                library_path,
                                clear_generics,
                                any_store_field,
                                name,
                                variant,
                                offset,
                            )?,
                            variant_to_tokens(
                                true,
                                library_path,
                                clear_generics,
                                any_store_field,
                                name,
                                variant,
                                offset,
                            )?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()
                    .map(|variants| variants.into_iter().unzip())
            }
        }
    }
}

fn parse_store_modes(attrs: &[Attribute]) -> Result<Option<Vec<SubfieldMode>>> {
    let Some(attr) =
        attrs.iter().find(|attr| attr.meta.path().is_ident("store"))
    else {
        return Ok(None);
    };

    match &attr.meta {
        Meta::List(list) => Punctuated::<SubfieldMode, Comma>::parse_terminated
            .parse2(list.tokens.clone())
            .map(|modes| Some(modes.into_iter().collect()))
            .map_err(|error| Error::new_spanned(list, error)),
        _ => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
fn field_to_tokens(
    idx: usize,
    include_body: bool,
    modes: Option<&[SubfieldMode]>,
    library_path: &proc_macro2::TokenStream,
    orig_ident: Option<&Ident>,
    _generics: &Generics,
    clear_generics: &Generics,
    any_store_field: &Ident,
    name: &Ident,
    ty: &Type,
) -> Result<TokenStream> {
    let ident = if orig_ident.is_none() {
        let idx = Ident::new(&format!("field{idx}"), Span::call_site());
        quote! { #idx }
    } else {
        quote! { #orig_ident }
    };
    let locator = if orig_ident.is_none() {
        let idx = Index::from(idx);
        quote! { #idx }
    } else {
        quote! { #ident }
    };

    if let Some(modes) = modes {
        if modes.len() == 1 {
            let mode = &modes[0];
            match mode {
                SubfieldMode::Keyed(keyed_by, key_ty) => {
                    let signature = quote! {
                        #[track_caller]
                        fn #ident(self) ->  #library_path::KeyedSubfield<#any_store_field, #name #clear_generics, #key_ty, #ty>
                    };
                    return Ok(if include_body {
                        quote! {
                            #signature {
                                #library_path::KeyedSubfield::new(
                                    self,
                                    #idx.into(),
                                    #keyed_by,
                                    |prev| &prev.#locator,
                                    |prev| &mut prev.#locator,
                                )
                            }
                        }
                    } else {
                        quote! { #signature; }
                    });
                }
                SubfieldMode::Skip => return Ok(quote! {}),
            }
        } else {
            return Err(Error::new(
                orig_ident
                    .map(|ident| ident.span())
                    .unwrap_or_else(Span::call_site),
                "multiple modes not currently supported",
            ));
        }
    }

    // default subfield
    Ok(if include_body {
        quote! {
            fn #ident(self) ->  #library_path::Subfield<#any_store_field, #name #clear_generics, #ty> {
                #library_path::Subfield::new(
                    self,
                    #idx.into(),
                    |prev| &prev.#locator,
                    |prev| &mut prev.#locator,
                )
            }
        }
    } else {
        quote! {
            fn #ident(self) ->  #library_path::Subfield<#any_store_field, #name #clear_generics, #ty>;
        }
    })
}

// Keyed fields have persistent key maps. Reserve separate path segments
// for them so variants (and their different key types) cannot share a map.
// Plain variant fields retain their existing positional paths.
fn enum_field_width(variants: &[Variant]) -> usize {
    variants
        .iter()
        .map(|variant| variant.fields.len())
        .max()
        .unwrap_or(0)
}

fn keyed_mode(field: &Field) -> Result<Option<(Box<ExprClosure>, Box<Type>)>> {
    Ok(parse_store_modes(&field.attrs)?
        .unwrap_or_default()
        .into_iter()
        .find_map(|mode| match mode {
            SubfieldMode::Keyed(key_fn, key_ty) => Some((key_fn, key_ty)),
            SubfieldMode::Skip => None,
        }))
}

fn variant_to_tokens(
    include_body: bool,
    library_path: &TokenStream,
    clear_generics: &Generics,
    any_store_field: &Ident,
    name: &Ident,
    variant: &Variant,
    keyed_offset: usize,
) -> Result<TokenStream> {
    let Variant { ident, fields, .. } = variant;
    let method =
        Ident::new(&ident.to_string().to_case(Case::Snake), ident.span());
    let variant_pattern = match fields {
        Fields::Unit => quote! { #name::#ident },
        Fields::Named(_) => quote! { #name::#ident { .. } },
        Fields::Unnamed(_) => quote! { #name::#ident ( .. ) },
    };
    let mut tokens = if include_body {
        quote! {
            fn #method(self) -> bool {
                match #library_path::StoreField::reader(&self) {
                    Some(reader) => {
                        #library_path::track_variant(&self);
                        matches!(&*reader, #variant_pattern)
                    }
                    None => false,
                }
            }
        }
    } else {
        quote! { fn #method(self) -> bool; }
    };

    for (index, field) in fields.iter().enumerate() {
        let field_ty = &field.ty;
        let (field_name, projection) = match &field.ident {
            Some(field_ident) => (
                field_ident.to_string(),
                quote! { #name::#ident { #field_ident: value, .. } },
            ),
            None => {
                let before = (0..index).map(|_| quote! { _, });
                (
                    index.to_string(),
                    quote! { #name::#ident( #(#before)* value, .. ) },
                )
            }
        };
        let accessor =
            Ident::new(&format!("{method}_{field_name}"), ident.span());
        let (field_type, constructor) = if let Some((key_fn, key_ty)) =
            keyed_mode(field)?
        {
            let segment = keyed_offset + index;
            (
                quote! { #library_path::KeyedSubfield<#any_store_field, #name #clear_generics, #key_ty, #field_ty> },
                quote! {
                    #library_path::KeyedSubfield::<#any_store_field, #name #clear_generics, #key_ty, #field_ty>::new_variant(
                        self,
                        #segment.into(),
                        #key_fn,
                        |value| matches!(value, #variant_pattern),
                        |value| match value {
                            #projection => value,
                            _ => unreachable!("keyed variant field checked under its guard"),
                        },
                        |value| match value {
                            #projection => value,
                            _ => unreachable!("keyed variant field checked under its guard"),
                        },
                    )
                },
            )
        } else {
            (
                quote! { #library_path::Subfield<#any_store_field, #name #clear_generics, #field_ty> },
                quote! {
                    #library_path::Subfield::new_variant(
                        self,
                        #index.into(),
                        |value| matches!(value, #variant_pattern),
                        |value| match value {
                            #projection => value,
                            _ => unreachable!("variant field checked under its guard"),
                        },
                        |value| match value {
                            #projection => value,
                            _ => unreachable!("variant field checked under its guard"),
                        },
                    )
                },
            )
        };
        let signature = quote! { fn #accessor(self) -> Option<#field_type> };
        tokens.extend(if include_body {
            quote! {
                #signature {
                    #library_path::track_variant(&self);
                    let matches = #library_path::StoreField::reader(&self)
                        .is_some_and(|reader| matches!(&*reader, #variant_pattern));
                    matches.then(|| #constructor)
                }
            }
        } else {
            quote! { #signature; }
        });
    }
    Ok(tokens)
}

struct PatchModel {
    pub name: Ident,
    pub generics: Generics,
    pub ty: PatchModelTy,
}

enum PatchModelTy {
    Struct { fields: Vec<Field> },
    Enum { variants: Vec<Variant> },
}

impl Parse for PatchModel {
    fn parse(input: ParseStream) -> Result<Self> {
        let input = syn::DeriveInput::parse(input)?;

        let ty = match input.data {
            syn::Data::Struct(s) => {
                let fields = match s.fields {
                    syn::Fields::Unit => {
                        return Err(Error::new_spanned(
                            s.semi_token,
                            "unit structs are not supported",
                        ));
                    }
                    syn::Fields::Named(fields) => {
                        fields.named.into_iter().collect::<Vec<_>>()
                    }
                    syn::Fields::Unnamed(fields) => {
                        fields.unnamed.into_iter().collect::<Vec<_>>()
                    }
                };

                PatchModelTy::Struct { fields }
            }
            syn::Data::Enum(e) => PatchModelTy::Enum {
                variants: e.variants.into_iter().collect(),
            },
            _ => {
                return Err(Error::new(
                    Span::call_site(),
                    "only structs and enums can be used with `Store`",
                ));
            }
        };

        Ok(Self {
            name: input.ident,
            generics: input.generics,
            ty,
        })
    }
}

impl PatchModel {
    fn expand(&self) -> Result<TokenStream> {
        let library_path = quote! { reactive_stores };
        let PatchModel { name, generics, ty } = &self;

        let body = match ty {
            PatchModelTy::Struct { fields } => {
                let fields = fields.iter().enumerate().map(|(idx, field)| {
                    let Field {
                        attrs, ident, ..
                    } = &field;
                    let locator = match &ident {
                        Some(ident) => Either::Left(ident),
                        None => Either::Right(Index::from(idx)),
                    };
                    let closure = parse_patch_closure(attrs)?;
                    let modes = parse_store_modes(attrs)?.unwrap_or_default();
                    // A field marked `#[store(skip)]` is opted out of store-field
                    // generation; it must also be opted out of patching, so the
                    // field's type need not implement `PatchField`.
                    let skip = modes
                        .iter()
                        .any(|mode| matches!(mode, SubfieldMode::Skip));
                    let keyed = modes
                        .into_iter()
                        .find_map(|subfield| match subfield {
                            SubfieldMode::Keyed(closure, _ty) => Some(closure),
                            SubfieldMode::Skip => None,
                        });

                    Ok(if skip {
                        // leave the field untouched; only keep the running
                        // path segment aligned for the following fields.
                        quote! {
                            new_path.replace_last(#idx + 1);
                        }
                    } else if let Some(closure) = closure {
                        let params = closure.inputs;
                        let body = closure.body;
                        quote! {
                            if new.#locator != self.#locator {
                                _ = {
                                    let (#params) = (&mut self.#locator, new.#locator);
                                    #body
                                };
                                notify(&new_path);
                            }
                            new_path.replace_last(#idx + 1);
                        }
                    } else if let Some(closure) = keyed {
                        quote! {
                            #library_path::patch_keyed_field(
                                &mut self.#locator,
                                new.#locator,
                                &new_path,
                                notify,
                                keys,
                                #closure,
                            );
                            new_path.replace_last(#idx + 1);
                        }
                    } else {
                        quote! {
                            #library_path::PatchField::patch_field(
                                &mut self.#locator,
                                new.#locator,
                                &new_path,
                                notify,
                                keys
                            );
                            new_path.replace_last(#idx + 1);
                        }
                    })
                }).collect::<Result<Vec<_>>>()?;
                quote! {
                    let mut new_path = path.clone();
                    new_path.push(0);
                    #(#fields)*
                }
            }
            PatchModelTy::Enum { variants } => {
                let width = enum_field_width(variants);
                let arms = variants.iter().enumerate().map(|(variant_index, variant)| {
                    let Variant { ident, fields, .. } = variant;
                    let mut old_fields = Vec::new();
                    let mut new_fields = Vec::new();
                    let mut patches = Vec::new();
                    for (index, field) in fields.iter().enumerate() {
                        let old = Ident::new(&format!("old_{index}"), ident.span());
                        let new = Ident::new(&format!("new_{index}"), ident.span());
                        if let Some(field_ident) = &field.ident {
                            old_fields.push(quote! { #field_ident: #old });
                            new_fields.push(quote! { #field_ident: #new });
                        } else {
                            old_fields.push(quote! { #old });
                            new_fields.push(quote! { #new });
                        }
                        let keyed = keyed_mode(field)?;
                        let segment = if keyed.is_some() {
                            width * (variant_index + 1) + index
                        } else {
                            index
                        };
                        let advance = if index == 0 {
                            quote! { new_path.push(#segment); }
                        } else {
                            quote! { new_path.replace_last(#segment); }
                        };
                        let patch = if let Some((key_fn, key_ty)) = keyed {
                            let field_ty = &field.ty;
                            quote! {
                                #library_path::patch_keyed_field::<#key_ty, #field_ty>(
                                    #old, #new, &new_path, notify, keys, #key_fn,
                                );
                            }
                        } else {
                            quote! {
                                #library_path::PatchField::patch_field(
                                    #old, #new, &new_path, notify, keys,
                                );
                            }
                        };
                        patches.push(quote! { #advance #patch });
                    }
                    let (old, new) = match fields {
                        Fields::Unit => (
                            quote! { #name::#ident },
                            quote! { #name::#ident },
                        ),
                        Fields::Named(_) => (
                            quote! { #name::#ident { #(#old_fields),* } },
                            quote! { #name::#ident { #(#new_fields),* } },
                        ),
                        Fields::Unnamed(_) => (
                            quote! { #name::#ident( #(#old_fields),* ) },
                            quote! { #name::#ident( #(#new_fields),* ) },
                        ),
                    };
                    let patch = (!patches.is_empty()).then(|| quote! {
                        let mut new_path = path.clone();
                        #(#patches)*
                    });
                    Ok(quote! { (#old, #new) => { #patch } })
                }).collect::<Result<Vec<_>>>()?;

                quote! {
                    match (&mut *self, new) {
                        #(#arms)*
                        // discriminant changed: replace the whole value and
                        // notify the enum's own path, which wakes subscribers of
                        // every variant accessor (they track `this` on this path);
                        // keyed fields below it lost or gained every row.
                        (this, new) => {
                            *this = new;
                            #library_path::patch_replaced(path, notify, keys);
                        }
                    }
                }
            }
        };

        let clear_generics = remove_constraint_from_generics(generics);
        let params = clear_generics.params;
        let where_clause = &generics.where_clause;

        // read access
        Ok(quote! {
            #[automatically_derived]
            impl #generics #library_path::PatchField for #name <#params>
               #where_clause
            {
                fn patch_field(
                    &mut self,
                    new: Self,
                    path: &#library_path::StorePath,
                    notify: &mut dyn FnMut(&#library_path::StorePath),
                    keys: Option<&#library_path::KeyMap>,
                ) {
                    #body
                }
            }
        })
    }
}

fn parse_patch_closure(attrs: &[Attribute]) -> Result<Option<ExprClosure>> {
    let Some(attr) =
        attrs.iter().find(|attr| attr.meta.path().is_ident("patch"))
    else {
        return Ok(None);
    };

    let Meta::List(list) = &attr.meta else {
        return Err(Error::new_spanned(
            &attr.meta,
            "needs to be as `#[patch(|this, new| ...)]`",
        ));
    };
    let closures = Punctuated::<ExprClosure, Comma>::parse_terminated
        .parse2(list.tokens.clone())
        .map_err(|error| Error::new_spanned(list, error))?;
    let mut iter = closures.iter();
    let closure = iter.next().cloned().ok_or_else(|| {
        Error::new_spanned(
            list,
            "expected one closure, as in `#[patch(|this, new| ...)]`",
        )
    })?;
    if let Some(extra) = iter.next() {
        return Err(Error::new_spanned(
            extra,
            "expected exactly one closure in `#[patch(...)]`, but found more \
             than one",
        ));
    }
    if closure.inputs.len() != 2 {
        return Err(Error::new_spanned(
            &closure.inputs,
            "patch closure should have TWO params as in #[patch(|this, new| \
             ...)]",
        ));
    }
    Ok(Some(closure))
}

enum Either<A, B> {
    Left(A),
    Right(B),
}

impl<A: ToTokens, B: ToTokens> ToTokens for Either<A, B> {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        match self {
            Either::Left(a) => a.to_tokens(tokens),
            Either::Right(b) => b.to_tokens(tokens),
        }
    }
}
